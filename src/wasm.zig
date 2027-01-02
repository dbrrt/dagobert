//! WebAssembly C-ABI and linear-memory session interface for browser runtimes.
//!
//! Exposes instant client-side workflow validation, zero-hop in-WASM execution
//! for portable node types (`template`, `json`, `guard`, `coalesce`, `rank`, `switch`,
//! `chunk`, `aggregate`, `extract`, `map`),
//! and step-driven generation of worker `submit` / `cancel` frames for remote
//! WebSocket or local browser Web Workers.

const std = @import("std");
const builtin = @import("builtin");
const Cache = @import("Cache.zig");
const dag = @import("dag.zig");
const eval_runner = @import("eval_runner.zig");
const Executor = @import("Executor.zig");
const graph_export = @import("graph_export.zig");
const plan_export = @import("plan_export.zig");
const protocol = @import("protocol.zig");
const Scheduler = @import("Scheduler.zig");
const Trace = @import("Trace.zig");
const workflow = @import("workflow.zig");
const aggregate_exec = @import("executor/aggregate.zig");
const chunk_exec = @import("executor/chunk.zig");
const coalesce_exec = @import("executor/coalesce.zig");
const embed_exec = @import("executor/embed.zig");
const extract_exec = @import("executor/extract.zig");
const guard_exec = @import("executor/guard.zig");
const http_exec = @import("executor/http.zig");
const json_exec = @import("executor/json.zig");
const llm_exec = @import("executor/llm.zig");
const map_exec = @import("executor/map.zig");
const rank_exec = @import("executor/rank.zig");
const switch_exec = @import("executor/switch.zig");
const template_exec = @import("executor/template.zig");
const Allocator = std.mem.Allocator;

const wasm_gpa: Allocator = if (builtin.cpu.arch == .wasm32)
    std.heap.wasm_allocator
else
    std.heap.smp_allocator;

var output_buf: std.ArrayListUnmanaged(u8) = .empty;

const PendingBackoff = struct {
    active: bool = false,
    attempt: u32 = 0,
    delay_ms: u64 = 0,
    start_us: u64 = 0,
    reason: []const u8 = "",
};

const Session = struct {
    id: u32,
    arena: std.heap.ArenaAllocator,
    wf: workflow.Workflow,
    graph: dag.Graph,
    scheduler: Scheduler,
    local_mask: []bool,
    cache: ?Cache = null,
    active_cache_keys: []?[]const u8,
    trace: ?Trace = null,
    trace_finalized: bool = false,
    clock_us: u64 = 0,
    dispatch_start_us: []u64,
    dispatch_attempt: []u32,
    pending_backoffs: []PendingBackoff,
};

var sessions: std.AutoHashMapUnmanaged(u32, *Session) = .empty;
var next_session_id: u32 = 1;

fn setOutputBytes(bytes: []const u8) void {
    output_buf.clearRetainingCapacity();
    output_buf.appendSlice(wasm_gpa, bytes) catch {};
}

fn failJson(msg: []const u8) u32 {
    var arena: std.heap.ArenaAllocator = .init(wasm_gpa);
    defer arena.deinit();
    const a = arena.allocator();

    const Payload = struct { ok: bool = false, @"error": []const u8 };
    const safe = Scheduler.toUtf8(a, msg) catch "internal error";
    const encoded = std.json.Stringify.valueAlloc(a, Payload{ .@"error" = safe }, .{}) catch
        "{\"ok\":false,\"error\":\"out of memory\"}";
    setOutputBytes(encoded);
    return 0;
}

fn okJson(arena: Allocator, value: anytype) u32 {
    const encoded = std.json.Stringify.valueAlloc(arena, value, .{}) catch return failJson("out of memory");
    setOutputBytes(encoded);
    return 1;
}

fn isPortableBuiltin(node_type: []const u8) bool {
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

const BuiltinCheck = union(enum) {
    unknown,
    checked: ?[]const u8,
};

fn validateBuiltinConfig(arena: Allocator, node_type: []const u8, with: std.json.ObjectMap) Allocator.Error!BuiltinCheck {
    if (std.mem.eql(u8, node_type, "template")) return .{ .checked = try template_exec.validateConfig(arena, with) };
    if (std.mem.eql(u8, node_type, "json")) return .{ .checked = try json_exec.validateConfig(arena, with) };
    if (std.mem.eql(u8, node_type, "guard")) return .{ .checked = try guard_exec.validateConfig(arena, with) };
    if (std.mem.eql(u8, node_type, "coalesce")) return .{ .checked = try coalesce_exec.validateConfig(arena, with) };
    if (std.mem.eql(u8, node_type, "rank")) return .{ .checked = try rank_exec.validateConfig(arena, with) };
    if (std.mem.eql(u8, node_type, "switch")) return .{ .checked = try switch_exec.validateConfig(arena, with) };
    if (std.mem.eql(u8, node_type, "chunk")) return .{ .checked = try chunk_exec.validateConfig(arena, with) };
    if (std.mem.eql(u8, node_type, "aggregate")) return .{ .checked = try aggregate_exec.validateConfig(arena, with) };
    if (std.mem.eql(u8, node_type, "extract")) return .{ .checked = try extract_exec.validateConfig(arena, with) };
    if (std.mem.eql(u8, node_type, "map")) return .{ .checked = try map_exec.validateConfig(arena, with) };
    if (std.mem.eql(u8, node_type, "http")) return .{ .checked = try http_exec.validateConfig(arena, with) };
    if (std.mem.eql(u8, node_type, "embed")) return .{ .checked = try embed_exec.validateConfig(arena, with) };
    if (std.mem.eql(u8, node_type, "llm")) return .{ .checked = try llm_exec.validateConfig(arena, with) };
    if (std.mem.eql(u8, node_type, "shell")) return .{ .checked = try validateShellConfig(arena, with) };
    return .unknown;
}

fn validateBuiltinReferences(arena: Allocator, node_type: []const u8, with: std.json.ObjectMap, refs: Executor.References) Allocator.Error!?[]const u8 {
    if (std.mem.eql(u8, node_type, "template")) return template_exec.validateConfigReferences(arena, with, refs);
    if (std.mem.eql(u8, node_type, "guard")) return guard_exec.validateConfigReferences(arena, with, refs);
    if (std.mem.eql(u8, node_type, "coalesce")) return coalesce_exec.validateConfigReferences(arena, with, refs);
    if (std.mem.eql(u8, node_type, "rank")) return rank_exec.validateConfigReferences(arena, with, refs);
    if (std.mem.eql(u8, node_type, "switch")) return switch_exec.validateConfigReferences(arena, with, refs);
    if (std.mem.eql(u8, node_type, "chunk")) return chunk_exec.validateConfigReferences(arena, with, refs);
    if (std.mem.eql(u8, node_type, "aggregate")) return aggregate_exec.validateConfigReferences(arena, with, refs);
    if (std.mem.eql(u8, node_type, "extract")) return extract_exec.validateConfigReferences(arena, with, refs);
    if (std.mem.eql(u8, node_type, "map")) return map_exec.validateConfigReferences(arena, with, refs);
    if (std.mem.eql(u8, node_type, "http")) return http_exec.validateConfigReferences(arena, with, refs);
    if (std.mem.eql(u8, node_type, "embed")) return embed_exec.validateConfigReferences(arena, with, refs);
    if (std.mem.eql(u8, node_type, "llm")) return llm_exec.validateConfigReferences(arena, with, refs);
    return null;
}

fn validateShellConfig(arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    for (with.keys()) |key| {
        if (!std.mem.eql(u8, key, "command")) {
            return try std.fmt.allocPrint(arena, "shell: unknown option \"{s}\"", .{key});
        }
    }
    if (with.get("command")) |cmd| {
        if (cmd == .string and std.mem.trim(u8, cmd.string, &std.ascii.whitespace).len > 0) return null;
    }
    return "shell: \"command\" must be a non-empty string";
}

fn evalPortable(arena: Allocator, node_type: []const u8, req: Executor.Request) Allocator.Error!Executor.Outcome {
    if (std.mem.eql(u8, node_type, "template")) return template_exec.eval(arena, req);
    if (std.mem.eql(u8, node_type, "json")) return json_exec.eval(arena, req);
    if (std.mem.eql(u8, node_type, "guard")) return guard_exec.eval(arena, req);
    if (std.mem.eql(u8, node_type, "coalesce")) return coalesce_exec.eval(arena, req);
    if (std.mem.eql(u8, node_type, "rank")) return rank_exec.eval(arena, req);
    if (std.mem.eql(u8, node_type, "switch")) return switch_exec.eval(arena, req);
    if (std.mem.eql(u8, node_type, "chunk")) return chunk_exec.eval(arena, req);
    if (std.mem.eql(u8, node_type, "aggregate")) return aggregate_exec.eval(arena, req);
    if (std.mem.eql(u8, node_type, "extract")) return extract_exec.eval(arena, req);
    if (std.mem.eql(u8, node_type, "map")) return map_exec.eval(arena, req);
    unreachable;
}

fn parseStringList(arena: Allocator, val: std.json.Value, what: []const u8, diag: *[]const u8) error{ InvalidInput, OutOfMemory }![]const []const u8 {
    if (val != .array) {
        diag.* = try std.fmt.allocPrint(arena, "\"{s}\" must be an array of strings", .{what});
        return error.InvalidInput;
    }
    const out = try arena.alloc([]const u8, val.array.items.len);
    for (val.array.items, out) |item, *dst| {
        if (item != .string or item.string.len == 0) {
            diag.* = try std.fmt.allocPrint(arena, "\"{s}\" entries must be non-empty strings", .{what});
            return error.InvalidInput;
        }
        dst.* = item.string;
    }
    return out;
}

fn containsStr(haystack: []const []const u8, needle: []const u8) bool {
    for (haystack) |item| if (std.mem.eql(u8, item, needle)) return true;
    return false;
}

fn validateWorkflowForWasm(
    arena: Allocator,
    wf: workflow.Workflow,
    worker_caps: ?[]const []const u8,
    local_types: []const []const u8,
    diag: *[]const u8,
) error{ InvalidWorkflow, OutOfMemory }!dag.Graph {
    const vertices = try arena.alloc(dag.Node, wf.nodes.len);
    for (wf.nodes, vertices) |node, *v| v.* = .{ .id = node.id, .depends_on = node.depends_on };
    const graph = dag.Graph.init(arena, vertices, diag) catch |err| switch (err) {
        error.InvalidGraph => return error.InvalidWorkflow,
        error.OutOfMemory => |oom| return oom,
    };
    try workflow.validateWhenCrossRefs(arena, wf, diag);
    try workflow.validateOutputCrossRefs(arena, wf, diag);

    for (wf.nodes) |node| {
        const runs_local = isPortableBuiltin(node.type) and containsStr(local_types, node.type);
        switch (try validateBuiltinConfig(arena, node.type, node.with)) {
            .checked => |maybe_problem| {
                if (maybe_problem) |problem| {
                    diag.* = try std.fmt.allocPrint(arena, "node \"{s}\": {s}", .{ node.id, problem });
                    return error.InvalidWorkflow;
                }
                if (try validateBuiltinReferences(arena, node.type, node.with, .{ .inputs = wf.inputs, .depends_on = node.depends_on })) |problem| {
                    diag.* = try std.fmt.allocPrint(arena, "node \"{s}\": {s}", .{ node.id, problem });
                    return error.InvalidWorkflow;
                }
                if (!runs_local) {
                    if (worker_caps) |caps| {
                        if (!containsStr(caps, node.type)) {
                            diag.* = try std.fmt.allocPrint(
                                arena,
                                "node \"{s}\" requires worker capability \"{s}\", which no connected worker provides",
                                .{ node.id, node.type },
                            );
                            return error.InvalidWorkflow;
                        }
                    }
                }
            },
            .unknown => {
                // Custom external worker node type: valid only if declared in `worker_caps`.
                if (worker_caps) |caps| {
                    if (containsStr(caps, node.type)) continue;
                }
                diag.* = try std.fmt.allocPrint(arena, "node \"{s}\" has unknown type \"{s}\"", .{ node.id, node.type });
                return error.InvalidWorkflow;
            },
        }
    }
    return graph;
}

const default_local_types: []const []const u8 = &.{ "template", "json", "guard", "coalesce", "rank", "switch", "chunk", "aggregate", "extract", "map" };

pub export fn dagobert_abi_version() u32 {
    return protocol.protocol_version;
}

pub export fn dagobert_alloc(len: usize) ?[*]u8 {
    if (len == 0) return null;
    const slice = wasm_gpa.alloc(u8, len) catch return null;
    return slice.ptr;
}

pub export fn dagobert_free(ptr: ?[*]u8, len: usize) void {
    const p = ptr orelse return;
    if (len == 0) return;
    wasm_gpa.free(p[0..len]);
}

pub export fn dagobert_output_ptr() ?[*]const u8 {
    if (output_buf.items.len == 0) return null;
    return output_buf.items.ptr;
}

pub export fn dagobert_output_len() usize {
    return output_buf.items.len;
}

/// Validates a YAML workflow and optional JSON array of connected worker
/// capabilities. Writes structured inspection JSON into the output buffer.
pub export fn dagobert_validate(
    yaml_ptr: [*]const u8,
    yaml_len: usize,
    caps_ptr: ?[*]const u8,
    caps_len: usize,
) u32 {
    var arena: std.heap.ArenaAllocator = .init(wasm_gpa);
    defer arena.deinit();
    const a = arena.allocator();

    var diag: []const u8 = "";
    var caps: ?[]const []const u8 = null;
    var check_inputs: ?std.json.ObjectMap = null;
    if (caps_ptr != null and caps_len > 0) {
        const parsed = std.json.parseFromSliceLeaky(std.json.Value, a, caps_ptr.?[0..caps_len], .{}) catch {
            return failJson("capabilities must be valid JSON");
        };
        switch (parsed) {
            .array => {
                caps = parseStringList(a, parsed, "capabilities", &diag) catch |err| switch (err) {
                    error.InvalidInput => return failJson(diag),
                    error.OutOfMemory => return failJson("out of memory"),
                };
            },
            .object => |obj| {
                for (obj.keys()) |key| {
                    if (std.mem.eql(u8, key, "capabilities")) {
                        const v = obj.get(key).?;
                        if (v != .null) {
                            caps = parseStringList(a, v, "capabilities", &diag) catch |err| switch (err) {
                                error.InvalidInput => return failJson(diag),
                                error.OutOfMemory => return failJson("out of memory"),
                            };
                        }
                    } else if (std.mem.eql(u8, key, "inputs")) {
                        const v = obj.get(key).?;
                        if (v != .null) {
                            if (v != .object) return failJson("\"inputs\" must be a JSON object");
                            check_inputs = v.object;
                        }
                    } else {
                        const msg = std.fmt.allocPrint(a, "unknown validate option \"{s}\"", .{key}) catch return failJson("out of memory");
                        return failJson(msg);
                    }
                }
            },
            else => return failJson("\"capabilities\" must be an array of strings or options object"),
        }
    }

    const wf = workflow.parse(a, yaml_ptr[0..yaml_len], &diag) catch |err| switch (err) {
        error.InvalidWorkflow => return failJson(diag),
        error.OutOfMemory => return failJson("out of memory"),
    };
    const graph = validateWorkflowForWasm(a, wf, caps, default_local_types, &diag) catch |err| switch (err) {
        error.InvalidWorkflow => return failJson(diag),
        error.OutOfMemory => return failJson("out of memory"),
    };
    if (check_inputs) |inp_map| {
        _ = workflow.resolveInputsJson(a, wf.inputs, inp_map, &diag) catch |err| switch (err) {
            error.InvalidWorkflow => return failJson(diag),
            error.OutOfMemory => return failJson("out of memory"),
        };
    }

    const InputSummary = struct {
        name: []const u8,
        type: []const u8,
        required: bool,
        default: ?[]const u8 = null,
        description: []const u8 = "",
    };
    const input_summaries = a.alloc(InputSummary, wf.inputs.len) catch return failJson("out of memory");
    for (wf.inputs, input_summaries) |inp, *dst| {
        dst.* = .{
            .name = inp.name,
            .type = @tagName(inp.type),
            .required = inp.required,
            .default = inp.default,
            .description = inp.description,
        };
    }

    const OutputSummary = struct {
        name: []const u8,
        node: []const u8,
        pointer: ?[]const u8 = null,
        default: ?[]const u8 = null,
        optional: bool = false,
        description: []const u8 = "",
    };
    const output_summaries = a.alloc(OutputSummary, wf.outputs.len) catch return failJson("out of memory");
    for (wf.outputs, output_summaries) |out_spec, *dst| {
        dst.* = .{
            .name = out_spec.name,
            .node = out_spec.node,
            .pointer = out_spec.pointer,
            .default = out_spec.default,
            .optional = out_spec.optional,
            .description = out_spec.description,
        };
    }

    const NodeSummary = struct {
        id: []const u8,
        type: []const u8,
        depends_on: []const []const u8,
        execution: []const u8,
        timeout_ms: ?u64 = null,
        max_attempts: u32 = 1,
        on_error: []const u8 = "fail",
        join: []const u8 = "all",
        has_when: bool = false,
        cache: bool = false,
    };
    const summaries = a.alloc(NodeSummary, wf.nodes.len) catch return failJson("out of memory");
    for (wf.nodes, summaries) |n, *s| {
        s.* = .{
            .id = n.id,
            .type = n.type,
            .depends_on = n.depends_on,
            .execution = if (isPortableBuiltin(n.type)) "local" else "worker",
            .timeout_ms = n.timeout_ms,
            .max_attempts = n.retry.max_attempts,
            .on_error = @tagName(n.on_error),
            .join = @tagName(n.join),
            .has_when = n.when != null,
            .cache = n.cache,
        };
    }
    const order = a.alloc([]const u8, graph.order.len) catch return failJson("out of memory");
    for (graph.order, order) |idx, *id| id.* = wf.nodes[idx].id;

    return okJson(a, .{
        .ok = true,
        .name = wf.name,
        .budget = wf.budget,
        .inputs = input_summaries,
        .outputs = output_summaries,
        .nodes = summaries,
        .order = order,
    });
}

/// Validates a YAML workflow and exports its static DAG representation in
/// `mermaid` (default), `dot`, or `json` format. `opts` may be empty, a format
/// name ("mermaid" | "dot" | "json"), or an options JSON object.
pub export fn dagobert_graph(
    yaml_ptr: [*]const u8,
    yaml_len: usize,
    opts_ptr: ?[*]const u8,
    opts_len: usize,
) u32 {
    var arena: std.heap.ArenaAllocator = .init(wasm_gpa);
    defer arena.deinit();
    const a = arena.allocator();

    var diag: []const u8 = "";
    var format: graph_export.Format = .mermaid;
    var caps: ?[]const []const u8 = null;

    if (opts_ptr != null and opts_len > 0) {
        const raw = std.mem.trim(u8, opts_ptr.?[0..opts_len], &std.ascii.whitespace);
        if (raw.len > 0) {
            if (raw[0] == '{') {
                const parsed = std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{}) catch {
                    return failJson("graph options must be valid JSON");
                };
                if (parsed != .object) return failJson("graph options must be a JSON object");
                for (parsed.object.keys()) |key| {
                    if (std.mem.eql(u8, key, "format")) {
                        const v = parsed.object.get(key).?;
                        if (v != .null) {
                            if (v != .string) return failJson("\"format\" must be \"mermaid\", \"dot\", or \"json\"");
                            format = graph_export.parseFormat(v.string) orelse
                                return failJson("\"format\" must be \"mermaid\", \"dot\", or \"json\"");
                        }
                    } else if (std.mem.eql(u8, key, "capabilities")) {
                        const v = parsed.object.get(key).?;
                        if (v != .null) {
                            caps = parseStringList(a, v, "capabilities", &diag) catch |err| switch (err) {
                                error.InvalidInput => return failJson(diag),
                                error.OutOfMemory => return failJson("out of memory"),
                            };
                        }
                    } else {
                        const msg = std.fmt.allocPrint(a, "unknown graph option \"{s}\"", .{key}) catch return failJson("out of memory");
                        return failJson(msg);
                    }
                }
            } else {
                format = graph_export.parseFormat(raw) orelse
                    return failJson("\"format\" must be \"mermaid\", \"dot\", or \"json\"");
            }
        }
    }

    const wf = workflow.parse(a, yaml_ptr[0..yaml_len], &diag) catch |err| switch (err) {
        error.InvalidWorkflow => return failJson(diag),
        error.OutOfMemory => return failJson("out of memory"),
    };
    const graph = validateWorkflowForWasm(a, wf, caps, default_local_types, &diag) catch |err| switch (err) {
        error.InvalidWorkflow => return failJson(diag),
        error.OutOfMemory => return failJson("out of memory"),
    };
    const rendered = graph_export.render(a, wf, graph, format) catch return failJson("out of memory");
    return okJson(a, .{
        .ok = true,
        .format = @tagName(format),
        .output = rendered,
    });
}

/// Validates a YAML workflow and computes a zero-side-effect topological wave
/// execution plan in `json` (default) or `text` format.
pub export fn dagobert_plan(
    yaml_ptr: [*]const u8,
    yaml_len: usize,
    opts_ptr: ?[*]const u8,
    opts_len: usize,
) u32 {
    var arena: std.heap.ArenaAllocator = .init(wasm_gpa);
    defer arena.deinit();
    const a = arena.allocator();

    var maybe_cache: ?Cache = null;
    defer if (maybe_cache) |*mc| mc.deinit();

    var diag: []const u8 = "";
    var format: plan_export.Format = .json;
    var caps: ?[]const []const u8 = null;
    var local_types: []const []const u8 = default_local_types;
    var provided_inputs: std.json.ObjectMap = .empty;
    var resume_results: []const Scheduler.Result = &.{};

    if (opts_ptr != null and opts_len > 0) {
        const raw = std.mem.trim(u8, opts_ptr.?[0..opts_len], &std.ascii.whitespace);
        if (raw.len > 0) {
            if (raw[0] == '{') {
                const parsed = std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{}) catch {
                    return failJson("plan options must be valid JSON");
                };
                if (parsed != .object) return failJson("plan options must be a JSON object");
                for (parsed.object.keys()) |key| {
                    if (std.mem.eql(u8, key, "format")) {
                        const v = parsed.object.get(key).?;
                        if (v != .null) {
                            if (v != .string) return failJson("\"format\" must be \"text\" or \"json\"");
                            format = plan_export.parseFormat(v.string) orelse
                                return failJson("\"format\" must be \"text\" or \"json\"");
                        }
                    } else if (std.mem.eql(u8, key, "capabilities")) {
                        const v = parsed.object.get(key).?;
                        if (v != .null) {
                            caps = parseStringList(a, v, "capabilities", &diag) catch |err| switch (err) {
                                error.InvalidInput => return failJson(diag),
                                error.OutOfMemory => return failJson("out of memory"),
                            };
                        }
                    } else if (std.mem.eql(u8, key, "local_types")) {
                        const v = parsed.object.get(key).?;
                        if (v != .null) {
                            local_types = parseStringList(a, v, "local_types", &diag) catch |err| switch (err) {
                                error.InvalidInput => return failJson(diag),
                                error.OutOfMemory => return failJson("out of memory"),
                            };
                        }
                    } else if (std.mem.eql(u8, key, "inputs")) {
                        const v = parsed.object.get(key).?;
                        if (v != .null) {
                            if (v != .object) return failJson("\"inputs\" must be a JSON object");
                            provided_inputs = v.object;
                        }
                    } else if (std.mem.eql(u8, key, "resume_from")) {
                        const v = parsed.object.get(key).?;
                        if (v != .null) {
                            const raw_cp = std.json.Stringify.valueAlloc(a, v, .{}) catch return failJson("out of memory");
                            resume_results = Scheduler.parseCheckpoint(a, raw_cp, &diag) catch |err| switch (err) {
                                error.InvalidCheckpoint => return failJson(diag),
                                error.OutOfMemory => return failJson("out of memory"),
                            };
                        }
                    } else if (std.mem.eql(u8, key, "cache")) {
                        const v = parsed.object.get(key).?;
                        switch (v) {
                            .null => {},
                            .bool => |b| {
                                if (b) {
                                    if (maybe_cache) |*mc| mc.deinit();
                                    maybe_cache = Cache.init(wasm_gpa);
                                }
                            },
                            .object, .array => {
                                if (maybe_cache) |*mc| mc.deinit();
                                maybe_cache = Cache.parseValue(wasm_gpa, a, v, &diag) catch |err| switch (err) {
                                    error.InvalidCache => return failJson(diag),
                                    error.OutOfMemory => return failJson("out of memory"),
                                };
                            },
                            else => return failJson("\"cache\" must be a boolean, cache object, or entries array"),
                        }
                    } else {
                        const msg = std.fmt.allocPrint(a, "unknown plan option \"{s}\"", .{key}) catch return failJson("out of memory");
                        return failJson(msg);
                    }
                }
            } else {
                format = plan_export.parseFormat(raw) orelse
                    return failJson("\"format\" must be \"text\" or \"json\"");
            }
        }
    }

    const wf = workflow.parse(a, yaml_ptr[0..yaml_len], &diag) catch |err| switch (err) {
        error.InvalidWorkflow => return failJson(diag),
        error.OutOfMemory => return failJson("out of memory"),
    };
    const graph = validateWorkflowForWasm(a, wf, caps, local_types, &diag) catch |err| switch (err) {
        error.InvalidWorkflow => return failJson(diag),
        error.OutOfMemory => return failJson("out of memory"),
    };
    const wf_inputs = workflow.resolveInputsJson(a, wf.inputs, provided_inputs, &diag) catch |err| switch (err) {
        error.InvalidWorkflow => return failJson(diag),
        error.OutOfMemory => return failJson("out of memory"),
    };

    const plan = plan_export.build(a, wf, graph, .{
        .workflow_inputs = wf_inputs,
        .resume_from = resume_results,
        .cache = if (maybe_cache) |*mc| mc else null,
        .local_types = local_types,
    }, &diag) catch |err| switch (err) {
        error.InvalidCheckpoint => return failJson(diag),
        error.OutOfMemory => return failJson("out of memory"),
    };
    const rendered = plan_export.formatPlan(a, plan, format) catch return failJson("out of memory");

    return okJson(a, .{
        .ok = true,
        .format = @tagName(format),
        .plan = plan,
        .output = rendered,
    });
}

/// Evaluates an offline `.eval.yaml` suite against a YAML workflow inside WASM
/// using portable zero-hop built-ins and deterministic per-case `mocks`.
pub export fn dagobert_eval(
    wf_ptr: [*]const u8,
    wf_len: usize,
    suite_ptr: [*]const u8,
    suite_len: usize,
    opts_ptr: ?[*]const u8,
    opts_len: usize,
) u32 {
    var arena: std.heap.ArenaAllocator = .init(wasm_gpa);
    defer arena.deinit();
    const a = arena.allocator();

    var diag: []const u8 = "";
    var format: eval_runner.Format = .json;
    var filter: ?[]const u8 = null;

    if (opts_ptr != null and opts_len > 0) {
        const raw = std.mem.trim(u8, opts_ptr.?[0..opts_len], &std.ascii.whitespace);
        if (raw.len > 0) {
            if (raw[0] == '{') {
                const parsed = std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{}) catch {
                    return failJson("eval options must be valid JSON");
                };
                if (parsed != .object) return failJson("eval options must be a JSON object");
                for (parsed.object.keys()) |key| {
                    if (std.mem.eql(u8, key, "format")) {
                        const v = parsed.object.get(key).?;
                        if (v != .null) {
                            if (v != .string) return failJson("\"format\" must be \"text\" or \"json\"");
                            format = eval_runner.parseFormat(v.string) orelse
                                return failJson("\"format\" must be \"text\" or \"json\"");
                        }
                    } else if (std.mem.eql(u8, key, "filter")) {
                        const v = parsed.object.get(key).?;
                        if (v != .null) {
                            if (v != .string) return failJson("\"filter\" must be a string");
                            if (v.string.len > 0) filter = v.string;
                        }
                    } else {
                        const msg = std.fmt.allocPrint(a, "unknown eval option \"{s}\"", .{key}) catch return failJson("out of memory");
                        return failJson(msg);
                    }
                }
            } else {
                format = eval_runner.parseFormat(raw) orelse
                    return failJson("\"format\" must be \"text\" or \"json\"");
            }
        }
    }

    const wf_bytes = wf_ptr[0..wf_len];
    if (!std.unicode.utf8ValidateSlice(wf_bytes)) {
        return failJson("workflow YAML is not valid UTF-8");
    }
    const suite_bytes = suite_ptr[0..suite_len];
    if (!std.unicode.utf8ValidateSlice(suite_bytes)) {
        return failJson("eval suite YAML is not valid UTF-8");
    }

    const wf = workflow.parse(a, wf_bytes, &diag) catch |err| switch (err) {
        error.InvalidWorkflow => return failJson(diag),
        error.OutOfMemory => return failJson("out of memory"),
    };
    const suite = eval_runner.parseSuite(a, suite_bytes, &diag) catch |err| switch (err) {
        error.InvalidSuite => return failJson(diag),
        error.OutOfMemory => return failJson("out of memory"),
    };
    const report = eval_runner.runPortableOptions(a, wf, suite, .{ .filter = filter }, &diag) catch |err| switch (err) {
        error.InvalidSuite, error.InvalidWorkflow => return failJson(diag),
        error.OutOfMemory => return failJson("out of memory"),
    };
    const rendered = eval_runner.render(a, report, format) catch return failJson("out of memory");

    return okJson(a, .{
        .ok = true,
        .format = @tagName(format),
        .report = report,
        .output = rendered,
    });
}

/// Creates a new DAG execution session. Returns the non-zero session handle on
/// success (and writes metadata to output), or 0 on validation/parse error.
pub export fn dagobert_session_new(
    yaml_ptr: [*]const u8,
    yaml_len: usize,
    opts_ptr: ?[*]const u8,
    opts_len: usize,
) u32 {
    var session_arena: std.heap.ArenaAllocator = .init(wasm_gpa);
    var maybe_cache: ?Cache = null;
    var keep_resources = false;
    defer if (!keep_resources) {
        if (maybe_cache) |*mc| mc.deinit();
        session_arena.deinit();
    };
    const a = session_arena.allocator();

    var diag: []const u8 = "";
    var concurrency: usize = 4;
    var worker_caps: ?[]const []const u8 = null;
    var local_types: []const []const u8 = default_local_types;
    var resume_results: []const Scheduler.Result = &.{};
    var provided_inputs: std.json.ObjectMap = .empty;
    var enable_trace = false;

    if (opts_ptr != null and opts_len > 0) {
        const parsed = std.json.parseFromSliceLeaky(std.json.Value, a, opts_ptr.?[0..opts_len], .{}) catch {
            return failJson("options must be valid JSON");
        };
        if (parsed != .object) {
            return failJson("options must be a JSON object");
        }
        const obj = parsed.object;
        for (obj.keys()) |key| {
            if (std.mem.eql(u8, key, "concurrency")) {
                const v = obj.get(key).?;
                if (v != .integer or v.integer <= 0) {
                    return failJson("\"concurrency\" must be a positive integer");
                }
                concurrency = @intCast(v.integer);
            } else if (std.mem.eql(u8, key, "capabilities")) {
                const v = obj.get(key).?;
                if (v != .null) {
                    worker_caps = parseStringList(a, v, "capabilities", &diag) catch {
                        const err_copy = wasm_gpa.dupe(u8, diag) catch "invalid capabilities";
                        defer if (err_copy.ptr != "invalid capabilities".ptr) wasm_gpa.free(err_copy);
                        return failJson(err_copy);
                    };
                }
            } else if (std.mem.eql(u8, key, "local_types")) {
                const v = obj.get(key).?;
                local_types = parseStringList(a, v, "local_types", &diag) catch {
                    const err_copy = wasm_gpa.dupe(u8, diag) catch "invalid local_types";
                    defer if (err_copy.ptr != "invalid local_types".ptr) wasm_gpa.free(err_copy);
                    return failJson(err_copy);
                };
            } else if (std.mem.eql(u8, key, "resume_from")) {
                const v = obj.get(key).?;
                if (v != .null) {
                    const raw_cp = std.json.Stringify.valueAlloc(a, v, .{}) catch {
                        return failJson("out of memory");
                    };
                    resume_results = Scheduler.parseCheckpoint(a, raw_cp, &diag) catch {
                        const err_copy = wasm_gpa.dupe(u8, diag) catch "invalid checkpoint";
                        defer if (err_copy.ptr != "invalid checkpoint".ptr) wasm_gpa.free(err_copy);
                        return failJson(err_copy);
                    };
                }
            } else if (std.mem.eql(u8, key, "inputs")) {
                const v = obj.get(key).?;
                if (v != .null) {
                    if (v != .object) {
                        return failJson("\"inputs\" must be a JSON object");
                    }
                    provided_inputs = v.object;
                }
            } else if (std.mem.eql(u8, key, "cache")) {
                const v = obj.get(key).?;
                switch (v) {
                    .null => {},
                    .bool => |b| {
                        if (b) {
                            if (maybe_cache) |*mc| mc.deinit();
                            maybe_cache = Cache.init(wasm_gpa);
                        }
                    },
                    .object, .array => {
                        if (maybe_cache) |*mc| mc.deinit();
                        maybe_cache = Cache.parseValue(wasm_gpa, a, v, &diag) catch |err| switch (err) {
                            error.InvalidCache => {
                                const err_copy = wasm_gpa.dupe(u8, diag) catch "invalid cache";
                                defer if (err_copy.ptr != "invalid cache".ptr) wasm_gpa.free(err_copy);
                                return failJson(err_copy);
                            },
                            error.OutOfMemory => return failJson("out of memory"),
                        };
                    },
                    else => return failJson("\"cache\" must be a boolean, cache object, or entries array"),
                }
            } else if (std.mem.eql(u8, key, "trace")) {
                const v = obj.get(key).?;
                switch (v) {
                    .null => {},
                    .bool => |b| enable_trace = b,
                    else => return failJson("\"trace\" must be a boolean"),
                }
            } else {
                const msg = std.fmt.allocPrint(wasm_gpa, "unknown session option \"{s}\"", .{key}) catch {
                    return failJson("unknown session option");
                };
                defer wasm_gpa.free(msg);
                return failJson(msg);
            }
        }
    }

    const wf = workflow.parse(a, yaml_ptr[0..yaml_len], &diag) catch |err| switch (err) {
        error.InvalidWorkflow => {
            const copy = wasm_gpa.dupe(u8, diag) catch "invalid workflow";
            defer if (copy.ptr != "invalid workflow".ptr) wasm_gpa.free(copy);
            return failJson(copy);
        },
        error.OutOfMemory => return failJson("out of memory"),
    };

    const graph = validateWorkflowForWasm(a, wf, worker_caps, local_types, &diag) catch |err| switch (err) {
        error.InvalidWorkflow => {
            const copy = wasm_gpa.dupe(u8, diag) catch "invalid workflow";
            defer if (copy.ptr != "invalid workflow".ptr) wasm_gpa.free(copy);
            return failJson(copy);
        },
        error.OutOfMemory => return failJson("out of memory"),
    };

    const workflow_inputs = workflow.resolveInputsJson(a, wf.inputs, provided_inputs, &diag) catch |err| switch (err) {
        error.InvalidWorkflow => {
            const copy = wasm_gpa.dupe(u8, diag) catch "invalid inputs";
            defer if (copy.ptr != "invalid inputs".ptr) wasm_gpa.free(copy);
            return failJson(copy);
        },
        error.OutOfMemory => return failJson("out of memory"),
    };

    var sched = Scheduler.initWithInputs(a, wf, graph, concurrency, workflow_inputs) catch {
        return failJson("out of memory");
    };
    if (resume_results.len > 0) {
        sched.resumeFrom(a, resume_results, &diag) catch |err| switch (err) {
            error.InvalidCheckpoint => {
                const copy = wasm_gpa.dupe(u8, diag) catch "invalid checkpoint";
                defer if (copy.ptr != "invalid checkpoint".ptr) wasm_gpa.free(copy);
                return failJson(copy);
            },
            error.OutOfMemory => return failJson("out of memory"),
        };
    }

    const local_mask = a.alloc(bool, wf.nodes.len) catch return failJson("out of memory");
    for (wf.nodes, local_mask) |n, *flag| {
        flag.* = isPortableBuiltin(n.type) and containsStr(local_types, n.type);
    }

    const active_cache_keys = a.alloc(?[]const u8, wf.nodes.len) catch return failJson("out of memory");
    @memset(active_cache_keys, null);

    const dispatch_start_us = a.alloc(u64, wf.nodes.len) catch return failJson("out of memory");
    @memset(dispatch_start_us, 0);
    const dispatch_attempt = a.alloc(u32, wf.nodes.len) catch return failJson("out of memory");
    @memset(dispatch_attempt, 0);
    const pending_backoffs = a.alloc(PendingBackoff, wf.nodes.len) catch return failJson("out of memory");
    @memset(pending_backoffs, .{});

    var maybe_trace: ?Trace = null;
    if (enable_trace) {
        var tr: Trace = .empty;
        const wf_lane = std.fmt.allocPrint(a, "workflow: {s}", .{wf.name}) catch return failJson("out of memory");
        tr.recordLaneName(a, 0, wf_lane) catch return failJson("out of memory");
        for (wf.nodes, 0..) |node, idx| {
            const lane = std.fmt.allocPrint(a, "{s} [{s}]", .{ node.id, node.type }) catch return failJson("out of memory");
            tr.recordLaneName(a, @intCast(idx + 1), lane) catch return failJson("out of memory");
        }
        maybe_trace = tr;
    }

    const handle = next_session_id;
    next_session_id +%= 1;
    if (next_session_id == 0) next_session_id = 1;

    const sess = wasm_gpa.create(Session) catch return failJson("out of memory");
    sess.* = .{
        .id = handle,
        .arena = session_arena,
        .wf = wf,
        .graph = graph,
        .scheduler = sched,
        .local_mask = local_mask,
        .cache = maybe_cache,
        .active_cache_keys = active_cache_keys,
        .trace = maybe_trace,
        .dispatch_start_us = dispatch_start_us,
        .dispatch_attempt = dispatch_attempt,
        .pending_backoffs = pending_backoffs,
    };
    sessions.put(wasm_gpa, handle, sess) catch {
        wasm_gpa.destroy(sess);
        return failJson("out of memory");
    };
    keep_resources = true;

    _ = okJson(sess.arena.allocator(), .{
        .ok = true,
        .session = handle,
        .name = wf.name,
        .budget = wf.budget,
        .budget_exceeded = sess.scheduler.budget_exceeded,
        .total_nodes = wf.nodes.len,
    });
    return handle;
}

/// Evaluates ready portable nodes synchronously inside WASM and returns a batch
/// of protocol `submit` frames for any ready external worker nodes.
pub export fn dagobert_session_step(handle: u32) u32 {
    const sess = sessions.get(handle) orelse return failJson("unknown session handle");
    const a = sess.arena.allocator();

    var scratch: std.heap.ArenaAllocator = .init(wasm_gpa);
    defer scratch.deinit();
    const sa = scratch.allocator();

    var local_completed: std.ArrayList(Scheduler.Result) = .empty;
    var cached_completed: std.ArrayList(Scheduler.Result) = .empty;
    var scheduled_retries: std.ArrayList(Scheduler.RetrySchedule) = .empty;
    var skipped_nodes: std.ArrayList(Scheduler.SkipEvent) = .empty;
    var dispatch_raw: std.ArrayList(std.json.Value) = .empty;

    while (sess.scheduler.next(a) catch return failJson("out of memory")) |job| {
        var computed_cache_key: ?[]const u8 = null;
        if (job.node.cache) {
            if (sess.cache) |*cache_store| {
                const key = Cache.computeKey(a, job.node.type, job.node.with, job.inputs, job.workflow_inputs) catch return failJson("out of memory");
                if (cache_store.get(key)) |hit| {
                    const hit_us = sess.clock_us;
                    sess.clock_us += 1;
                    const res = sess.scheduler.completeCached(a, job.index, hit.output, hit.usage.model) catch return failJson("out of memory");
                    if (sess.trace) |*tr| {
                        tr.recordCacheHit(a, job.index, job.node.id, job.node.type, hit_us, hit.usage.model) catch return failJson("out of memory");
                    }
                    cached_completed.append(sa, res) catch return failJson("out of memory");
                    continue;
                }
                computed_cache_key = key;
            }
        }

        if (sess.local_mask[job.index]) {
            const start_us = sess.clock_us;
            const dur_us: u64 = 5;
            sess.clock_us += dur_us;
            sess.scheduler.noteElapsedMs(a, sess.clock_us / 1000) catch return failJson("out of memory");
            const outcome = evalPortable(a, job.node.type, .{
                .node_id = job.node.id,
                .with = job.node.with,
                .inputs = job.inputs,
                .workflow_inputs = job.workflow_inputs,
            }) catch return failJson("out of memory");
            switch (sess.scheduler.completeOutcome(a, job.index, outcome) catch return failJson("out of memory")) {
                .finished => |res| {
                    if (sess.trace) |*tr| {
                        const status_str = if (res.fallback_used)
                            "fallback"
                        else if (res.status == .succeeded)
                            "succeeded"
                        else
                            "failed";
                        const reason_opt = if (res.fallback_used)
                            res.@"error"
                        else if (res.status == .succeeded)
                            null
                        else
                            res.@"error";
                        tr.recordNodeAttempt(
                            a,
                            job.index,
                            job.node.id,
                            job.node.type,
                            job.attempt,
                            start_us,
                            dur_us,
                            status_str,
                            reason_opt,
                            res.usage,
                        ) catch return failJson("out of memory");
                    }
                    if (res.status == .succeeded and !res.fallback_used) {
                        if (computed_cache_key) |key| {
                            sess.cache.?.put(.{
                                .key = key,
                                .node_type = job.node.type,
                                .output = res.output,
                                .usage = res.usage,
                            }) catch return failJson("out of memory");
                        }
                    }
                    local_completed.append(sa, res) catch return failJson("out of memory");
                },
                .retry => |r| {
                    if (sess.trace) |*tr| {
                        tr.recordNodeAttempt(
                            a,
                            job.index,
                            job.node.id,
                            job.node.type,
                            job.attempt,
                            start_us,
                            dur_us,
                            "retrying",
                            r.reason,
                            outcome.usage,
                        ) catch return failJson("out of memory");
                    }
                    sess.pending_backoffs[r.index] = .{
                        .active = true,
                        .attempt = job.attempt,
                        .delay_ms = r.delay_ms,
                        .start_us = sess.clock_us,
                        .reason = a.dupe(u8, r.reason) catch return failJson("out of memory"),
                    };
                    scheduled_retries.append(sa, r) catch return failJson("out of memory");
                },
            }
            continue;
        }

        sess.active_cache_keys[job.index] = computed_cache_key;
        sess.dispatch_start_us[job.index] = sess.clock_us;
        sess.dispatch_attempt[job.index] = job.attempt;
        const req_id = std.fmt.allocPrint(sa, "{d}-{d}", .{ sess.id, job.index }) catch return failJson("out of memory");
        const encoded = protocol.encodeClient(sa, .{ .submit = .{
            .id = req_id,
            .node_id = job.node.id,
            .node_type = job.node.type,
            .timeout_ms = job.node.timeout_ms,
            .with = job.node.with,
            .inputs = job.inputs,
            .workflow_inputs = job.workflow_inputs,
        } }) catch return failJson("out of memory");
        const as_val = std.json.parseFromSliceLeaky(std.json.Value, sa, encoded, .{}) catch return failJson("out of memory");
        dispatch_raw.append(sa, as_val) catch return failJson("out of memory");
    }

    while (sess.scheduler.takeSkipped()) |sk| {
        if (sess.trace) |*tr| {
            tr.recordSkip(a, sk.index, sk.node, sess.wf.nodes[sk.index].type, sess.clock_us, sk.reason) catch return failJson("out of memory");
        }
        skipped_nodes.append(sa, sk) catch return failJson("out of memory");
    }

    return okJson(sa, .{
        .ok = true,
        .done = sess.scheduler.isDone(),
        .running = sess.scheduler.running,
        .budget_exceeded = sess.scheduler.budget_exceeded,
        .local_completed = local_completed.items,
        .cached_completed = cached_completed.items,
        .scheduled_retries = scheduled_retries.items,
        .skipped_nodes = skipped_nodes.items,
        .dispatch = dispatch_raw.items,
    });
}

/// Applies a worker `result` message to an in-flight node in `handle`.
pub export fn dagobert_session_complete(handle: u32, result_ptr: [*]const u8, result_len: usize) u32 {
    const sess = sessions.get(handle) orelse return failJson("unknown session handle");
    const a = sess.arena.allocator();

    var diag: []const u8 = "";
    const server_msg = protocol.decodeServer(a, result_ptr[0..result_len], &diag) catch {
        return failJson(diag);
    };
    if (server_msg != .result) return failJson("expected a \"result\" server message");
    const payload = server_msg.result;

    const index = resolveRequestIndex(sess, payload.id) orelse return failJson("unknown or completed request id");
    if (!sess.scheduler.in_flight[index]) return failJson("node is not currently in flight");

    const start_us = sess.dispatch_start_us[index];
    const attempt: u32 = if (sess.dispatch_attempt[index] > 0) sess.dispatch_attempt[index] else 1;
    const dur_us: u64 = if (payload.duration_ms > 0) payload.duration_ms * 1000 else 1000;
    const end_us = start_us + dur_us;
    if (end_us > sess.clock_us) sess.clock_us = end_us;
    sess.scheduler.noteElapsedMs(a, sess.clock_us / 1000) catch return failJson("out of memory");

    const completion = sess.scheduler.completeOutcome(a, index, .{
        .output = payload.output,
        .failure = payload.failure,
        .usage = payload.usage,
    }) catch return failJson("out of memory");

    switch (completion) {
        .finished => |completed| {
            if (sess.trace) |*tr| {
                const status_str = if (completed.fallback_used)
                    "fallback"
                else if (completed.status == .succeeded)
                    "succeeded"
                else if (sess.scheduler.canceled)
                    "canceled"
                else
                    "failed";
                const reason_opt = if (completed.fallback_used)
                    completed.@"error"
                else if (completed.status == .succeeded)
                    null
                else
                    completed.@"error";
                tr.recordNodeAttempt(
                    a,
                    index,
                    sess.wf.nodes[index].id,
                    sess.wf.nodes[index].type,
                    attempt,
                    start_us,
                    dur_us,
                    status_str,
                    reason_opt,
                    completed.usage,
                ) catch return failJson("out of memory");
            }
            if (completed.status == .succeeded and !completed.fallback_used and sess.wf.nodes[index].cache) {
                if (sess.cache) |*cache_store| {
                    if (sess.active_cache_keys[index]) |key| {
                        cache_store.put(.{
                            .key = key,
                            .node_type = sess.wf.nodes[index].type,
                            .output = completed.output,
                            .usage = completed.usage,
                        }) catch return failJson("out of memory");
                    }
                }
            }
        },
        .retry => |r| {
            if (sess.trace) |*tr| {
                tr.recordNodeAttempt(
                    a,
                    index,
                    sess.wf.nodes[index].id,
                    sess.wf.nodes[index].type,
                    attempt,
                    start_us,
                    dur_us,
                    "retrying",
                    r.reason,
                    payload.usage,
                ) catch return failJson("out of memory");
            }
            sess.pending_backoffs[r.index] = .{
                .active = true,
                .attempt = attempt,
                .delay_ms = r.delay_ms,
                .start_us = sess.clock_us,
                .reason = a.dupe(u8, r.reason) catch return failJson("out of memory"),
            };
        },
    }

    var scratch: std.heap.ArenaAllocator = .init(wasm_gpa);
    defer scratch.deinit();
    const sa = scratch.allocator();
    var cancel_ids: []const []const u8 = &.{};
    if (sess.scheduler.budget_exceeded != null and sess.scheduler.running > 0) {
        const active = sess.scheduler.activeIndices(sa) catch return failJson("out of memory");
        const ids = sa.alloc([]const u8, active.len) catch return failJson("out of memory");
        for (active, ids) |idx, *id| {
            id.* = std.fmt.allocPrint(sa, "{d}-{d}", .{ sess.id, idx }) catch return failJson("out of memory");
            if (sess.trace) |*tr| {
                const act_start = sess.dispatch_start_us[idx];
                const act_dur = @max(1, sess.clock_us -| act_start);
                if (act_start + act_dur > sess.clock_us) sess.clock_us = act_start + act_dur;
                const act_attempt: u32 = if (sess.dispatch_attempt[idx] > 0) sess.dispatch_attempt[idx] else 1;
                tr.recordNodeAttempt(
                    a,
                    idx,
                    sess.wf.nodes[idx].id,
                    sess.wf.nodes[idx].type,
                    act_attempt,
                    act_start,
                    act_dur,
                    "canceled",
                    "canceled",
                    .{},
                ) catch return failJson("out of memory");
            }
        }
        sess.scheduler.abortInFlightTasks();
        cancel_ids = ids;
    }

    var skipped_nodes: std.ArrayList(Scheduler.SkipEvent) = .empty;
    while (sess.scheduler.takeSkipped()) |sk| {
        if (sess.trace) |*tr| {
            tr.recordSkip(a, sk.index, sk.node, sess.wf.nodes[sk.index].type, sess.clock_us, sk.reason) catch return failJson("out of memory");
        }
        skipped_nodes.append(sa, sk) catch return failJson("out of memory");
    }
    return switch (completion) {
        .finished => |completed| okJson(sa, .{
            .ok = true,
            .result = completed,
            .skipped_nodes = skipped_nodes.items,
            .budget_exceeded = sess.scheduler.budget_exceeded,
            .cancel_ids = cancel_ids,
            .done = sess.scheduler.isDone(),
            .running = sess.scheduler.running,
        }),
        .retry => |r| okJson(sa, .{
            .ok = true,
            .retry = r,
            .skipped_nodes = skipped_nodes.items,
            .budget_exceeded = sess.scheduler.budget_exceeded,
            .cancel_ids = cancel_ids,
            .done = sess.scheduler.isDone(),
            .running = sess.scheduler.running,
        }),
    };
}

/// Releases a retry-waiting node back onto the ready queue after its backoff
/// timer fires in the browser host.
pub export fn dagobert_session_wake_retry(handle: u32, index: u32) u32 {
    const sess = sessions.get(handle) orelse return failJson("unknown session handle");
    const a = sess.arena.allocator();
    const idx: usize = index;
    var had_backoff = false;
    var pb: PendingBackoff = .{};
    if (idx < sess.pending_backoffs.len and sess.pending_backoffs[idx].active) {
        pb = sess.pending_backoffs[idx];
        sess.pending_backoffs[idx].active = false;
        had_backoff = true;
        const backoff_dur_us: u64 = if (pb.delay_ms > 0) pb.delay_ms * 1000 else 1;
        const end_us = pb.start_us + backoff_dur_us;
        if (end_us > sess.clock_us) sess.clock_us = end_us;
        sess.scheduler.noteElapsedMs(a, sess.clock_us / 1000) catch return failJson("out of memory");
    }
    const released = sess.scheduler.releaseRetry(a, index) catch {
        return failJson("out of memory");
    };
    if (had_backoff) {
        if (sess.trace) |*tr| {
            const backoff_dur_us: u64 = if (pb.delay_ms > 0) pb.delay_ms * 1000 else 1;
            tr.recordRetryBackoff(
                a,
                idx,
                sess.wf.nodes[idx].id,
                sess.wf.nodes[idx].type,
                pb.attempt,
                pb.delay_ms,
                pb.start_us,
                backoff_dur_us,
                pb.reason,
            ) catch return failJson("out of memory");
        }
    }
    var scratch: std.heap.ArenaAllocator = .init(wasm_gpa);
    defer scratch.deinit();
    return okJson(scratch.allocator(), .{
        .ok = true,
        .released = released,
        .budget_exceeded = sess.scheduler.budget_exceeded,
        .done = sess.scheduler.isDone(),
    });
}

/// Advances monotonic elapsed run time (milliseconds) and aborts in-flight
/// worker nodes if `budget.max_duration_ms` is exceeded.
pub export fn dagobert_session_note_elapsed(handle: u32, elapsed_ms: u32) u32 {
    const sess = sessions.get(handle) orelse return failJson("unknown session handle");
    const a = sess.arena.allocator();

    const target_us: u64 = @as(u64, elapsed_ms) * 1000;
    if (target_us > sess.clock_us) sess.clock_us = target_us;
    sess.scheduler.noteElapsedMs(a, sess.clock_us / 1000) catch return failJson("out of memory");

    var scratch: std.heap.ArenaAllocator = .init(wasm_gpa);
    defer scratch.deinit();
    const sa = scratch.allocator();
    var cancel_ids: []const []const u8 = &.{};
    if (sess.scheduler.budget_exceeded != null and sess.scheduler.running > 0) {
        const active = sess.scheduler.activeIndices(sa) catch return failJson("out of memory");
        const ids = sa.alloc([]const u8, active.len) catch return failJson("out of memory");
        for (active, ids) |idx, *id| {
            id.* = std.fmt.allocPrint(sa, "{d}-{d}", .{ sess.id, idx }) catch return failJson("out of memory");
            if (sess.trace) |*tr| {
                const act_start = sess.dispatch_start_us[idx];
                const act_dur = @max(1, sess.clock_us -| act_start);
                if (act_start + act_dur > sess.clock_us) sess.clock_us = act_start + act_dur;
                const act_attempt: u32 = if (sess.dispatch_attempt[idx] > 0) sess.dispatch_attempt[idx] else 1;
                tr.recordNodeAttempt(
                    a,
                    idx,
                    sess.wf.nodes[idx].id,
                    sess.wf.nodes[idx].type,
                    act_attempt,
                    act_start,
                    act_dur,
                    "canceled",
                    "canceled",
                    .{},
                ) catch return failJson("out of memory");
            }
        }
        sess.scheduler.abortInFlightTasks();
        cancel_ids = ids;
    }

    var skipped_nodes: std.ArrayList(Scheduler.SkipEvent) = .empty;
    while (sess.scheduler.takeSkipped()) |sk| {
        if (sess.trace) |*tr| {
            tr.recordSkip(a, sk.index, sk.node, sess.wf.nodes[sk.index].type, sess.clock_us, sk.reason) catch return failJson("out of memory");
        }
        skipped_nodes.append(sa, sk) catch return failJson("out of memory");
    }

    return okJson(sa, .{
        .ok = true,
        .budget_exceeded = sess.scheduler.budget_exceeded,
        .cancel_ids = cancel_ids,
        .skipped_nodes = skipped_nodes.items,
        .done = sess.scheduler.isDone(),
        .running = sess.scheduler.running,
    });
}

/// Cancels the session, aborts all in-flight worker tasks, and returns the list
/// of active request IDs so the browser host can transmit `cancel` frames.
pub export fn dagobert_session_cancel(handle: u32) u32 {
    const sess = sessions.get(handle) orelse return failJson("unknown session handle");
    const a = sess.arena.allocator();

    var scratch: std.heap.ArenaAllocator = .init(wasm_gpa);
    defer scratch.deinit();
    const sa = scratch.allocator();

    const active = sess.scheduler.activeIndices(sa) catch return failJson("out of memory");
    const cancel_ids = sa.alloc([]const u8, active.len) catch return failJson("out of memory");
    for (active, cancel_ids) |idx, *id| {
        id.* = std.fmt.allocPrint(sa, "{d}-{d}", .{ sess.id, idx }) catch return failJson("out of memory");
        if (sess.trace) |*tr| {
            const start_us = sess.dispatch_start_us[idx];
            const dur_us = @max(1, sess.clock_us -| start_us);
            if (start_us + dur_us > sess.clock_us) sess.clock_us = start_us + dur_us;
            const attempt: u32 = if (sess.dispatch_attempt[idx] > 0) sess.dispatch_attempt[idx] else 1;
            tr.recordNodeAttempt(
                a,
                idx,
                sess.wf.nodes[idx].id,
                sess.wf.nodes[idx].type,
                attempt,
                start_us,
                dur_us,
                "canceled",
                "canceled",
                .{},
            ) catch return failJson("out of memory");
        }
    }
    sess.scheduler.abortInFlight();

    return okJson(sa, .{
        .ok = true,
        .done = sess.scheduler.isDone(),
        .cancel_ids = cancel_ids,
    });
}

/// Returns a JSON checkpoint of all succeeded nodes so far.
pub export fn dagobert_session_checkpoint(handle: u32) u32 {
    const sess = sessions.get(handle) orelse return failJson("unknown session handle");
    var scratch: std.heap.ArenaAllocator = .init(wasm_gpa);
    defer scratch.deinit();
    const sa = scratch.allocator();

    const cp = sess.scheduler.checkpoint(sa) catch return failJson("out of memory");
    return okJson(sa, .{
        .ok = true,
        .checkpoint = cp,
    });
}

/// Returns the current content-addressed memoization cache snapshot for `handle`.
pub export fn dagobert_session_cache(handle: u32) u32 {
    const sess = sessions.get(handle) orelse return failJson("unknown session handle");
    var scratch: std.heap.ArenaAllocator = .init(wasm_gpa);
    defer scratch.deinit();
    const sa = scratch.allocator();

    const entries: []const Cache.Entry = if (sess.cache) |*cache_store|
        cache_store.entriesSorted(sa) catch return failJson("out of memory")
    else
        &.{};
    return okJson(sa, .{
        .ok = true,
        .version = Cache.current_version,
        .entries = entries,
    });
}

fn finalizeSessionTrace(sess: *Session, report: Scheduler.Report) Allocator.Error!void {
    if (sess.trace_finalized) return;
    if (sess.trace) |*tr| {
        const a = sess.arena.allocator();
        const end_us = @max(1, sess.clock_us);
        for (sess.pending_backoffs, 0..) |*pb, idx| {
            if (pb.active) {
                pb.active = false;
                try tr.recordRetryBackoff(
                    a,
                    idx,
                    sess.wf.nodes[idx].id,
                    sess.wf.nodes[idx].type,
                    pb.attempt,
                    pb.delay_ms,
                    pb.start_us,
                    end_us -| pb.start_us,
                    pb.reason,
                );
            }
        }
        for (sess.graph.order) |idx| {
            const st = if (sess.scheduler.results[idx]) |r| r.status else .skipped;
            if (st == .skipped and sess.scheduler.skip_kind[idx] != .condition) {
                const reason = if (sess.scheduler.skip_kind[idx] == .dependency)
                    "upstream dependency failed"
                else if (sess.scheduler.budget_exceeded) |b|
                    b
                else
                    "canceled";
                try tr.recordSkip(a, idx, sess.wf.nodes[idx].id, sess.wf.nodes[idx].type, end_us, reason);
            }
        }
        try tr.recordWorkflowSpan(a, sess.wf.name, end_us, report);
        sess.trace_finalized = true;
    }
}

/// Returns the sanitized Chrome Trace Event (`chrome://tracing` / Perfetto)
/// timeline document for `handle` when created with `trace: true`.
pub export fn dagobert_session_trace(handle: u32) u32 {
    const sess = sessions.get(handle) orelse return failJson("unknown session handle");
    if (sess.trace == null) return failJson("trace collection is not enabled on this session");

    if (!sess.trace_finalized and sess.scheduler.running == 0) {
        const report = sess.scheduler.finish(sess.arena.allocator()) catch return failJson("out of memory");
        finalizeSessionTrace(sess, report) catch return failJson("out of memory");
    }

    var scratch: std.heap.ArenaAllocator = .init(wasm_gpa);
    defer scratch.deinit();
    const sa = scratch.allocator();

    return okJson(sa, .{
        .ok = true,
        .displayTimeUnit = "ms",
        .traceEvents = sess.trace.?.events.items,
    });
}

/// Finalizes and returns the complete topological workflow report.
pub export fn dagobert_session_report(handle: u32) u32 {
    const sess = sessions.get(handle) orelse return failJson("unknown session handle");
    if (sess.scheduler.running > 0) return failJson("cannot finalize report while tasks are still running");

    var scratch: std.heap.ArenaAllocator = .init(wasm_gpa);
    defer scratch.deinit();
    const sa = scratch.allocator();

    const report = sess.scheduler.finish(sess.arena.allocator()) catch return failJson("out of memory");
    finalizeSessionTrace(sess, report) catch return failJson("out of memory");
    var outputs_obj: std.json.ObjectMap = .empty;
    for (report.outputs) |entry| {
        outputs_obj.put(sa, entry.name, .{ .string = entry.value }) catch return failJson("out of memory");
    }
    return okJson(sa, .{
        .ok = true,
        .succeeded = report.succeeded(),
        .failed = report.failed,
        .skipped = report.skipped,
        .condition_skipped = report.condition_skipped,
        .cached = report.cached,
        .fallbacks_used = report.fallbacks_used,
        .canceled = report.canceled,
        .budget_exceeded = report.budget_exceeded,
        .total_input_tokens = report.total_input_tokens,
        .total_output_tokens = report.total_output_tokens,
        .outputs = std.json.Value{ .object = outputs_obj },
        .results = report.results,
    });
}

pub export fn dagobert_session_free(handle: u32) void {
    if (sessions.fetchRemove(handle)) |kv| {
        if (kv.value.cache) |*c| c.deinit();
        kv.value.arena.deinit();
        wasm_gpa.destroy(kv.value);
    }
}

fn resolveRequestIndex(sess: *const Session, id: []const u8) ?usize {
    if (std.mem.cutScalar(u8, id, '-')) |parts| {
        const sid = std.fmt.parseInt(u32, parts[0], 10) catch null;
        const idx = std.fmt.parseInt(usize, parts[1], 10) catch null;
        if (sid != null and idx != null and sid.? == sess.id and idx.? < sess.wf.nodes.len) {
            return idx.?;
        }
    }
    for (sess.wf.nodes, 0..) |n, i| {
        if (std.mem.eql(u8, n.id, id)) return i;
    }
    return null;
}

const testing = std.testing;

fn lastOutputSlice() []const u8 {
    const ptr = dagobert_output_ptr() orelse return "";
    return ptr[0..dagobert_output_len()];
}

test "validates workflows, executes local portable nodes in-WASM, and dispatches worker frames" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf_yaml =
        \\name: hybrid-browser-dag
        \\nodes:
        \\  - id: prompt
        \\    type: template
        \\    with:
        \\      template: "Summarize {{vars.topic}}"
        \\      vars:
        \\        topic: Zig WASM
        \\  - id: ask
        \\    type: llm
        \\    depends_on: [prompt]
        \\    with:
        \\      model: gpt-4o-mini
        \\      prompt: "{{prompt}}"
        \\  - id: verify
        \\    type: guard
        \\    depends_on: [ask]
        \\    with:
        \\      not_empty: true
        \\      contains: WASM
    ;

    const caps = "[\"llm\"]";
    try testing.expectEqual(@as(u32, 1), dagobert_validate(wf_yaml.ptr, wf_yaml.len, caps.ptr, caps.len));
    try testing.expect(std.mem.indexOf(u8, lastOutputSlice(), "\"execution\":\"local\"") != null);

    // Rejects when required worker capability is missing.
    const no_caps = "[\"http\"]";
    try testing.expectEqual(@as(u32, 0), dagobert_validate(wf_yaml.ptr, wf_yaml.len, no_caps.ptr, no_caps.len));
    const err_json = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(std.mem.indexOf(u8, err_json.object.get("error").?.string, "requires worker capability \"llm\"") != null);

    const opts = "{\"concurrency\":2,\"capabilities\":[\"llm\"]}";
    const handle = dagobert_session_new(wf_yaml.ptr, wf_yaml.len, opts.ptr, opts.len);
    try testing.expect(handle != 0);
    defer dagobert_session_free(handle);

    // First step runs `prompt` locally in-WASM and immediately emits `submit` for `ask`!
    try testing.expectEqual(@as(u32, 1), dagobert_session_step(handle));
    const step1 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expectEqual(1, step1.object.get("local_completed").?.array.items.len);
    const dispatch = step1.object.get("dispatch").?.array.items;
    try testing.expectEqual(1, dispatch.len);
    const req_id = dispatch[0].object.get("id").?.string;
    try testing.expectEqualStrings("ask", dispatch[0].object.get("node_id").?.string);
    try testing.expectEqualStrings(
        "Summarize Zig WASM",
        dispatch[0].object.get("inputs").?.array.items[0].object.get("output").?.string,
    );

    // Feed worker result back; next step runs `verify` (guard) locally in-WASM and finishes!
    const worker_res = try protocol.encodeServer(a, .{ .result = .{
        .id = req_id,
        .output = "Zig WASM is fast",
        .usage = .{ .model = "gpt-4o-mini", .input_tokens = 9, .output_tokens = 4 },
    } });
    try testing.expectEqual(@as(u32, 1), dagobert_session_complete(handle, worker_res.ptr, worker_res.len));

    try testing.expectEqual(@as(u32, 1), dagobert_session_step(handle));
    const step2 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(step2.object.get("done").?.bool);

    try testing.expectEqual(@as(u32, 1), dagobert_session_report(handle));
    const rep = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(rep.object.get("succeeded").?.bool);
    try testing.expectEqual(9, rep.object.get("total_input_tokens").?.integer);
    try testing.expectEqual(4, rep.object.get("total_output_tokens").?.integer);
}

test "propagates timeout_ms to worker submit frames and drives retry wakeups via WASM ABI" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf_yaml =
        \\name: wasm-retry-timeout
        \\nodes:
        \\  - id: ask
        \\    type: llm
        \\    timeout_ms: 1500
        \\    retry:
        \\      max_attempts: 2
        \\      backoff_ms: 40
        \\    with:
        \\      model: gpt-4o-mini
        \\      prompt: hello
    ;

    const opts = "{\"capabilities\":[\"llm\"]}";
    const handle = dagobert_session_new(wf_yaml.ptr, wf_yaml.len, opts.ptr, opts.len);
    try testing.expect(handle != 0);
    defer dagobert_session_free(handle);

    try testing.expectEqual(@as(u32, 1), dagobert_session_step(handle));
    const step1 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    const sub1 = step1.object.get("dispatch").?.array.items[0].object;
    try testing.expectEqual(1500, sub1.get("timeout_ms").?.integer);
    const req_id = sub1.get("id").?.string;

    // First attempt fails -> returns `retry` metadata instead of finalizing!
    const fail_res = try protocol.encodeServer(a, .{ .result = .{
        .id = req_id,
        .failure = "rate limit",
        .usage = .{ .model = "gpt-4o-mini", .input_tokens = 4, .output_tokens = 0 },
    } });
    try testing.expectEqual(@as(u32, 1), dagobert_session_complete(handle, fail_res.ptr, fail_res.len));
    const comp1 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(!comp1.object.get("done").?.bool);
    const retry_obj = comp1.object.get("retry").?.object;
    try testing.expectEqual(2, retry_obj.get("attempt").?.integer);
    try testing.expectEqual(40, retry_obj.get("delay_ms").?.integer);
    const retry_idx: u32 = @intCast(retry_obj.get("index").?.integer);

    // Wake retry after backoff expires and dispatch attempt 2.
    try testing.expectEqual(@as(u32, 1), dagobert_session_wake_retry(handle, retry_idx));
    try testing.expectEqual(@as(u32, 1), dagobert_session_step(handle));
    const step2 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expectEqual(1, step2.object.get("dispatch").?.array.items.len);

    const ok_res = try protocol.encodeServer(a, .{ .result = .{
        .id = req_id,
        .output = "recovered",
        .usage = .{ .model = "gpt-4o-mini", .input_tokens = 4, .output_tokens = 3 },
    } });
    try testing.expectEqual(@as(u32, 1), dagobert_session_complete(handle, ok_res.ptr, ok_res.len));
    try testing.expectEqual(@as(u32, 1), dagobert_session_report(handle));
    const rep = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(rep.object.get("succeeded").?.bool);
    try testing.expectEqual(8, rep.object.get("total_input_tokens").?.integer);
    try testing.expectEqual(3, rep.object.get("total_output_tokens").?.integer);
    try testing.expectEqual(2, rep.object.get("results").?.array.items[0].object.get("attempts").?.integer);
}

test "evaluates typed workflow inputs, when predicates, and join:any inside WASM" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf_yaml =
        \\name: wasm-conditional
        \\inputs:
        \\  tier:
        \\    type: string
        \\  count:
        \\    type: integer
        \\    default: 3
        \\nodes:
        \\  - id: fast
        \\    type: template
        \\    when:
        \\      input: tier
        \\      equals: fast
        \\    with:
        \\      template: "fast({{inputs.count}})"
        \\  - id: deep
        \\    type: llm
        \\    when:
        \\      input: tier
        \\      equals: deep
        \\    with:
        \\      model: gpt-4o-mini
        \\      prompt: "deep({{inputs.count}})"
        \\  - id: finish
        \\    type: template
        \\    depends_on: [fast, deep]
        \\    join: any
        \\    with:
        \\      strict: false
        \\      template: "done:{{fast}}{{deep}}"
    ;

    const val_opts = "{\"capabilities\":[\"llm\"],\"inputs\":{\"tier\":\"fast\"}}";
    try testing.expectEqual(@as(u32, 1), dagobert_validate(wf_yaml.ptr, wf_yaml.len, val_opts.ptr, val_opts.len));
    const val_json = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expectEqual(2, val_json.object.get("inputs").?.array.items.len);
    try testing.expectEqualStrings("any", val_json.object.get("nodes").?.array.items[2].object.get("join").?.string);
    try testing.expect(val_json.object.get("nodes").?.array.items[0].object.get("has_when").?.bool);

    // Type mismatch in dagobert_validate options fails upfront.
    const bad_opts = "{\"capabilities\":[\"llm\"],\"inputs\":{\"tier\":123}}";
    try testing.expectEqual(@as(u32, 0), dagobert_validate(wf_yaml.ptr, wf_yaml.len, bad_opts.ptr, bad_opts.len));

    // When tier="fast", `deep` (worker llm node) is condition-skipped and everything completes zero-hop!
    const sess_opts = "{\"capabilities\":[\"llm\"],\"inputs\":{\"tier\":\"fast\",\"count\":7}}";
    const handle = dagobert_session_new(wf_yaml.ptr, wf_yaml.len, sess_opts.ptr, sess_opts.len);
    try testing.expect(handle != 0);
    defer dagobert_session_free(handle);

    try testing.expectEqual(@as(u32, 1), dagobert_session_step(handle));
    const step = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(step.object.get("done").?.bool);
    try testing.expectEqual(0, step.object.get("dispatch").?.array.items.len);
    try testing.expectEqual(1, step.object.get("skipped_nodes").?.array.items.len);
    try testing.expectEqualStrings("deep", step.object.get("skipped_nodes").?.array.items[0].object.get("node").?.string);

    try testing.expectEqual(@as(u32, 1), dagobert_session_report(handle));
    const rep = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(rep.object.get("succeeded").?.bool);
    try testing.expectEqual(1, rep.object.get("skipped").?.integer);
    try testing.expectEqual(1, rep.object.get("condition_skipped").?.integer);
    try testing.expectEqualStrings("done:fast(7)", rep.object.get("results").?.array.items[2].object.get("output").?.string);
}

test "executes when + join:any + coalesce zero-hop inside WASM" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf_yaml =
        \\name: wasm-coalesce-router
        \\inputs:
        \\  tier: { type: string }
        \\nodes:
        \\  - id: primary
        \\    type: template
        \\    when: { input: tier, equals: primary }
        \\    with: { template: "primary-hit" }
        \\  - id: secondary
        \\    type: template
        \\    when: { input: tier, equals: secondary }
        \\    with: { template: "secondary-hit" }
        \\  - id: joiner
        \\    type: coalesce
        \\    depends_on: [primary, secondary]
        \\    join: any
        \\    with:
        \\      prefer: [primary, secondary]
        \\      default: "fallback-hit"
    ;

    const opts = "{\"inputs\":{\"tier\":\"secondary\"}}";
    const handle = dagobert_session_new(wf_yaml.ptr, wf_yaml.len, opts.ptr, opts.len);
    try testing.expect(handle != 0);
    defer dagobert_session_free(handle);

    try testing.expectEqual(@as(u32, 1), dagobert_session_step(handle));
    const step = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(step.object.get("done").?.bool);
    try testing.expectEqual(0, step.object.get("dispatch").?.array.items.len);

    try testing.expectEqual(@as(u32, 1), dagobert_session_report(handle));
    const rep = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(rep.object.get("succeeded").?.bool);
    try testing.expectEqualStrings("secondary-hit", rep.object.get("results").?.array.items[2].object.get("output").?.string);
}

test "exports Mermaid, DOT, and JSON DAG graphs via dagobert_graph and rejects invalid formats" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf_yaml =
        \\name: wasm-graph-export
        \\inputs:
        \\  mode: { type: string, default: fast }
        \\nodes:
        \\  - id: ask
        \\    type: llm
        \\    timeout_ms: 4000
        \\    with:
        \\      model: gpt-4o-mini
        \\      prompt: "Mode {{inputs.mode}}"
        \\  - id: fast_out
        \\    type: template
        \\    depends_on: [ask]
        \\    when: { input: mode, equals: fast }
        \\    with:
        \\      template: "{{ask}}"
        \\  - id: merge
        \\    type: coalesce
        \\    depends_on: [fast_out]
        \\    join: any
        \\    with:
        \\      default: "none"
    ;

    // Default format (mermaid)
    try testing.expectEqual(@as(u32, 1), dagobert_graph(wf_yaml.ptr, wf_yaml.len, null, 0));
    const mmd_res = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expectEqualStrings("mermaid", mmd_res.object.get("format").?.string);
    try testing.expect(std.mem.startsWith(u8, mmd_res.object.get("output").?.string, "flowchart TD\n"));

    // Raw format string ("dot")
    const dot_fmt = "dot";
    try testing.expectEqual(@as(u32, 1), dagobert_graph(wf_yaml.ptr, wf_yaml.len, dot_fmt.ptr, dot_fmt.len));
    const dot_res = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expectEqualStrings("dot", dot_res.object.get("format").?.string);
    try testing.expect(std.mem.startsWith(u8, dot_res.object.get("output").?.string, "digraph \"wasm-graph-export\""));

    // JSON options object with capabilities check
    const json_opts = "{\"format\":\"json\",\"capabilities\":[\"llm\"]}";
    try testing.expectEqual(@as(u32, 1), dagobert_graph(wf_yaml.ptr, wf_yaml.len, json_opts.ptr, json_opts.len));
    const json_res = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expectEqualStrings("json", json_res.object.get("format").?.string);
    const inner = try std.json.parseFromSliceLeaky(std.json.Value, a, json_res.object.get("output").?.string, .{});
    try testing.expectEqual(@as(usize, 3), inner.object.get("nodes").?.array.items.len);

    // Rejects unknown format or missing capabilities
    const bad_fmt = "svg";
    try testing.expectEqual(@as(u32, 0), dagobert_graph(wf_yaml.ptr, wf_yaml.len, bad_fmt.ptr, bad_fmt.len));

    const missing_caps = "{\"format\":\"mermaid\",\"capabilities\":[\"http\"]}";
    try testing.expectEqual(@as(u32, 0), dagobert_graph(wf_yaml.ptr, wf_yaml.len, missing_caps.ptr, missing_caps.len));
}

test "resolves declared workflow outputs and zero-dispatch cache:true hits across WASM sessions" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf_yaml =
        \\name: wasm-cached-outputs
        \\inputs:
        \\  topic: { type: string, default: zig }
        \\nodes:
        \\  - id: ask
        \\    type: llm
        \\    cache: true
        \\    with:
        \\      model: gpt-4o-mini
        \\      prompt: "Explain {{inputs.topic}}"
        \\  - id: format
        \\    type: template
        \\    depends_on: [ask]
        \\    cache: true
        \\    with:
        \\      template: " Summary={{ask}}"
        \\      trim: true
        \\outputs:
        \\  answer:
        \\    node: ask
        \\    pointer: /answer
        \\  formatted: format
    ;

    const val_caps = "[\"llm\"]";
    try testing.expectEqual(@as(u32, 1), dagobert_validate(wf_yaml.ptr, wf_yaml.len, val_caps.ptr, val_caps.len));
    const val_json = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expectEqual(@as(usize, 2), val_json.object.get("outputs").?.array.items.len);
    try testing.expect(val_json.object.get("nodes").?.array.items[0].object.get("cache").?.bool);

    // Run 1: empty cache (`cache: true`) -> dispatches worker `ask`, runs `format`, populates cache.
    const opts1 = "{\"capabilities\":[\"llm\"],\"cache\":true}";
    const h1 = dagobert_session_new(wf_yaml.ptr, wf_yaml.len, opts1.ptr, opts1.len);
    try testing.expect(h1 != 0);
    defer dagobert_session_free(h1);

    try testing.expectEqual(@as(u32, 1), dagobert_session_step(h1));
    const step1 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    const dispatch1 = step1.object.get("dispatch").?.array.items;
    try testing.expectEqual(@as(usize, 1), dispatch1.len);
    const req_id = dispatch1[0].object.get("id").?.string;

    const worker_res = try protocol.encodeServer(a, .{ .result = .{
        .id = req_id,
        .output = "{\"answer\":\"Zig is deterministic\"}",
        .usage = .{ .model = "gpt-4o-mini", .input_tokens = 14, .output_tokens = 6 },
    } });
    try testing.expectEqual(@as(u32, 1), dagobert_session_complete(h1, worker_res.ptr, worker_res.len));
    try testing.expectEqual(@as(u32, 1), dagobert_session_step(h1));

    try testing.expectEqual(@as(u32, 1), dagobert_session_report(h1));
    const rep1 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(rep1.object.get("succeeded").?.bool);
    try testing.expectEqual(@as(i64, 0), rep1.object.get("cached").?.integer);
    try testing.expectEqual(@as(i64, 14), rep1.object.get("total_input_tokens").?.integer);
    try testing.expectEqualStrings("Zig is deterministic", rep1.object.get("outputs").?.object.get("answer").?.string);

    try testing.expectEqual(@as(u32, 1), dagobert_session_cache(h1));
    const cache_snap = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    const entries = cache_snap.object.get("entries").?.array.items;
    try testing.expectEqual(@as(usize, 2), entries.len);

    // Run 2: pass saved cache -> BOTH worker node `ask` and local node `format` hit zero-hop in one step!
    const cache_json = try std.json.Stringify.valueAlloc(a, .{
        .version = Cache.current_version,
        .entries = entries,
    }, .{});
    const opts2 = try std.fmt.allocPrint(a, "{{\"capabilities\":[\"llm\"],\"cache\":{s}}}", .{cache_json});
    const h2 = dagobert_session_new(wf_yaml.ptr, wf_yaml.len, opts2.ptr, opts2.len);
    try testing.expect(h2 != 0);
    defer dagobert_session_free(h2);

    try testing.expectEqual(@as(u32, 1), dagobert_session_step(h2));
    const step2 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(step2.object.get("done").?.bool);
    try testing.expectEqual(@as(usize, 0), step2.object.get("dispatch").?.array.items.len);
    try testing.expectEqual(@as(usize, 2), step2.object.get("cached_completed").?.array.items.len);

    try testing.expectEqual(@as(u32, 1), dagobert_session_report(h2));
    const rep2 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(rep2.object.get("succeeded").?.bool);
    try testing.expectEqual(@as(i64, 2), rep2.object.get("cached").?.integer);
    try testing.expectEqual(@as(i64, 0), rep2.object.get("total_input_tokens").?.integer);
    try testing.expectEqualStrings("Zig is deterministic", rep2.object.get("outputs").?.object.get("answer").?.string);
}

test "executes rank and switch nodes zero-hop inside WASM with zero workers" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf_yaml =
        \\name: wasm-zero-hop-rank-switch
        \\inputs:
        \\  query: { type: string, default: "webassembly browser" }
        \\  audience: { type: string, default: engineer }
        \\nodes:
        \\  - id: style
        \\    type: switch
        \\    with:
        \\      on: "{{inputs.audience}}"
        \\      cases:
        \\        engineer: "TECH"
        \\        exec: "EXEC"
        \\      default: "GEN"
        \\  - id: retrieve
        \\    type: rank
        \\    with:
        \\      metric: bm25
        \\      query: "{{inputs.query}}"
        \\      candidates:
        \\        - { id: d1, text: "SQLite local storage" }
        \\        - { id: d2, text: "WebAssembly browser zero-hop DAG execution" }
        \\      top_k: 1
        \\      output_format: top
        \\  - id: compose
        \\    type: template
        \\    depends_on: [style, retrieve]
        \\    with:
        \\      template: "[{{style}}] {{retrieve}}"
        \\outputs:
        \\  top_id:
        \\    node: retrieve
        \\    pointer: /id
        \\  banner: compose
    ;

    // Validate with empty worker capabilities (`[]`) proving `rank` & `switch` are 100% local!
    const empty_caps = "[]";
    try testing.expectEqual(@as(u32, 1), dagobert_validate(wf_yaml.ptr, wf_yaml.len, empty_caps.ptr, empty_caps.len));

    const opts = "{\"capabilities\":[]}";
    const handle = dagobert_session_new(wf_yaml.ptr, wf_yaml.len, opts.ptr, opts.len);
    try testing.expect(handle != 0);
    defer dagobert_session_free(handle);

    try testing.expectEqual(@as(u32, 1), dagobert_session_step(handle));
    const step = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(step.object.get("done").?.bool);
    try testing.expectEqual(@as(usize, 0), step.object.get("dispatch").?.array.items.len);
    try testing.expectEqual(@as(usize, 3), step.object.get("local_completed").?.array.items.len);

    try testing.expectEqual(@as(u32, 1), dagobert_session_report(handle));
    const rep = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(rep.object.get("succeeded").?.bool);
    try testing.expectEqualStrings("d2", rep.object.get("outputs").?.object.get("top_id").?.string);
    try testing.expect(std.mem.startsWith(u8, rep.object.get("outputs").?.object.get("banner").?.string, "[TECH] "));
}

test "computes dry-run topological wave plans via dagobert_plan with cache, resume, and condition prediction" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf_yaml =
        \\name: wasm-wave-plan
        \\inputs:
        \\  mode: { type: string, default: fast }
        \\nodes:
        \\  - id: seed_me
        \\    type: template
        \\    with:
        \\      template: "seeded-val"
        \\  - id: cached_ask
        \\    type: llm
        \\    cache: true
        \\    with:
        \\      model: gpt-4o-mini
        \\      prompt: "Mode {{inputs.mode}}"
        \\  - id: skipped_deep
        \\    type: llm
        \\    when:
        \\      input: mode
        \\      equals: deep
        \\    with:
        \\      model: gpt-4o-mini
        \\      prompt: "deep"
        \\  - id: joiner
        \\    type: template
        \\    depends_on: [seed_me, cached_ask, skipped_deep]
        \\    join: any
        \\    with:
        \\      strict: false
        \\      template: "{{seed_me}}|{{cached_ask}}"
        \\outputs:
        \\  final: joiner
    ;

    // Precompute cache entry for `cached_ask` with default input `mode=fast`.
    var with_map: std.json.ObjectMap = .empty;
    try with_map.put(a, "model", .{ .string = "gpt-4o-mini" });
    try with_map.put(a, "prompt", .{ .string = "Mode {{inputs.mode}}" });
    const wf_inputs = [_]Executor.Input{.{ .node = "mode", .output = "fast" }};
    const key = try Cache.computeKey(a, "llm", with_map, &.{}, &wf_inputs);

    const plan_opts = try std.fmt.allocPrint(
        a,
        "{{\"format\":\"json\",\"capabilities\":[\"llm\"],\"resume_from\":[{{\"node\":\"seed_me\",\"status\":\"succeeded\",\"output\":\"seeded-val\"}}],\"cache\":{{\"version\":1,\"entries\":[{{\"key\":\"{s}\",\"node_type\":\"llm\",\"output\":\"cached-ans\"}}]}}}}",
        .{key},
    );
    try testing.expectEqual(@as(u32, 1), dagobert_plan(wf_yaml.ptr, wf_yaml.len, plan_opts.ptr, plan_opts.len));
    const res = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expectEqualStrings("json", res.object.get("format").?.string);
    const plan_obj = res.object.get("plan").?.object;
    const summary = plan_obj.get("summary").?.object;
    try testing.expectEqual(@as(i64, 4), summary.get("total_nodes").?.integer);
    try testing.expectEqual(@as(i64, 2), summary.get("total_waves").?.integer);
    try testing.expectEqual(@as(i64, 3), summary.get("max_parallelism").?.integer);
    try testing.expectEqual(@as(i64, 1), summary.get("seeded").?.integer);
    try testing.expectEqual(@as(i64, 1), summary.get("cached").?.integer);
    try testing.expectEqual(@as(i64, 1), summary.get("skip_condition").?.integer);
    try testing.expectEqual(@as(i64, 1), summary.get("run").?.integer);

    // Text format option
    const text_opts = "{\"format\":\"text\",\"capabilities\":[\"llm\"]}";
    try testing.expectEqual(@as(u32, 1), dagobert_plan(wf_yaml.ptr, wf_yaml.len, text_opts.ptr, text_opts.len));
    const text_res = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expectEqualStrings("text", text_res.object.get("format").?.string);
    try testing.expect(std.mem.indexOf(u8, text_res.object.get("output").?.string, "Wave 0") != null);

    // Missing worker capability rejected
    const bad_caps = "{\"capabilities\":[]}";
    try testing.expectEqual(@as(u32, 0), dagobert_plan(wf_yaml.ptr, wf_yaml.len, bad_caps.ptr, bad_caps.len));
}

test "records sanitized Chrome Trace Event spans in WASM sessions via dagobert_session_trace" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf_yaml =
        \\name: wasm-trace-dag
        \\inputs:
        \\  secret_token: { type: string, default: "TOP_SECRET_INPUT_999" }
        \\nodes:
        \\  - id: prep
        \\    type: template
        \\    cache: true
        \\    with:
        \\      template: "Prompt with {{inputs.secret_token}}"
        \\  - id: skip_branch
        \\    type: template
        \\    when:
        \\      input: secret_token
        \\      equals: never
        \\    with:
        \\      template: "unused"
        \\  - id: ask
        \\    type: llm
        \\    depends_on: [prep]
        \\    retry:
        \\      max_attempts: 2
        \\      backoff_ms: 25
        \\    with:
        \\      model: gpt-4o-mini
        \\      prompt: "{{prep}}"
    ;

    // Session without trace: true rejects dagobert_session_trace
    const no_trace_opts = "{\"capabilities\":[\"llm\"]}";
    const h0 = dagobert_session_new(wf_yaml.ptr, wf_yaml.len, no_trace_opts.ptr, no_trace_opts.len);
    try testing.expect(h0 != 0);
    defer dagobert_session_free(h0);
    try testing.expectEqual(@as(u32, 0), dagobert_session_trace(h0));

    // Run 1 with trace: true & cache: true, exercising local node, condition skip, retry + backoff, and worker duration_ms
    const opts1 = "{\"capabilities\":[\"llm\"],\"cache\":true,\"trace\":true}";
    const h1 = dagobert_session_new(wf_yaml.ptr, wf_yaml.len, opts1.ptr, opts1.len);
    try testing.expect(h1 != 0);
    defer dagobert_session_free(h1);

    try testing.expectEqual(@as(u32, 1), dagobert_session_step(h1));
    const step1 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    const req_id = step1.object.get("dispatch").?.array.items[0].object.get("id").?.string;

    // First worker attempt fails with duration_ms = 12
    const fail_msg = try protocol.encodeServer(a, .{ .result = .{
        .id = req_id,
        .failure = "transient 429",
        .duration_ms = 12,
    } });
    try testing.expectEqual(@as(u32, 1), dagobert_session_complete(h1, fail_msg.ptr, fail_msg.len));
    const comp1 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    const retry_idx: u32 = @intCast(comp1.object.get("retry").?.object.get("index").?.integer);

    try testing.expectEqual(@as(u32, 1), dagobert_session_wake_retry(h1, retry_idx));
    try testing.expectEqual(@as(u32, 1), dagobert_session_step(h1));

    // Second worker attempt succeeds with duration_ms = 18 and confidential output
    const ok_msg = try protocol.encodeServer(a, .{ .result = .{
        .id = req_id,
        .output = "CONFIDENTIAL_MODEL_OUTPUT_777",
        .duration_ms = 18,
        .usage = .{ .model = "gpt-4o-mini", .input_tokens = 11, .output_tokens = 5 },
    } });
    try testing.expectEqual(@as(u32, 1), dagobert_session_complete(h1, ok_msg.ptr, ok_msg.len));
    try testing.expectEqual(@as(u32, 1), dagobert_session_report(h1));

    try testing.expectEqual(@as(u32, 1), dagobert_session_trace(h1));
    const raw_trace1 = try a.dupe(u8, lastOutputSlice());
    // Must never leak input values, prompts, or node outputs!
    try testing.expect(std.mem.indexOf(u8, raw_trace1, "TOP_SECRET_INPUT_999") == null);
    try testing.expect(std.mem.indexOf(u8, raw_trace1, "CONFIDENTIAL_MODEL_OUTPUT_777") == null);

    const tr1 = try std.json.parseFromSliceLeaky(std.json.Value, a, raw_trace1, .{});
    try testing.expectEqualStrings("ms", tr1.object.get("displayTimeUnit").?.string);
    const events1 = tr1.object.get("traceEvents").?.array.items;
    var saw_retry = false;
    var saw_skip = false;
    var saw_worker_dur = false;
    var saw_workflow = false;
    for (events1) |ev| {
        const cat = ev.object.get("cat").?.string;
        if (std.mem.eql(u8, cat, "retry")) saw_retry = true;
        if (std.mem.eql(u8, cat, "skip")) saw_skip = true;
        if (std.mem.eql(u8, cat, "node") and std.mem.eql(u8, ev.object.get("name").?.string, "ask")) {
            if (ev.object.get("dur").?.integer == 18_000) saw_worker_dur = true;
        }
        if (std.mem.eql(u8, cat, "workflow")) saw_workflow = true;
    }
    try testing.expect(saw_retry);
    try testing.expect(saw_skip);
    try testing.expect(saw_worker_dur);
    try testing.expect(saw_workflow);

    // Run 2 with warm cache verifies `cat: "cache"` span in WASM trace
    try testing.expectEqual(@as(u32, 1), dagobert_session_cache(h1));
    const snap = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    const cache_json = try std.json.Stringify.valueAlloc(a, .{
        .version = Cache.current_version,
        .entries = snap.object.get("entries").?.array.items,
    }, .{});
    const opts2 = try std.fmt.allocPrint(a, "{{\"capabilities\":[\"llm\"],\"trace\":true,\"cache\":{s}}}", .{cache_json});
    const h2 = dagobert_session_new(wf_yaml.ptr, wf_yaml.len, opts2.ptr, opts2.len);
    try testing.expect(h2 != 0);
    defer dagobert_session_free(h2);
    try testing.expectEqual(@as(u32, 1), dagobert_session_step(h2));
    const s2 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    const req2 = s2.object.get("dispatch").?.array.items[0].object.get("id").?.string;
    const ok2 = try protocol.encodeServer(a, .{ .result = .{ .id = req2, .output = "ok", .duration_ms = 5 } });
    try testing.expectEqual(@as(u32, 1), dagobert_session_complete(h2, ok2.ptr, ok2.len));
    try testing.expectEqual(@as(u32, 1), dagobert_session_report(h2));
    try testing.expectEqual(@as(u32, 1), dagobert_session_trace(h2));
    try testing.expect(std.mem.indexOf(u8, lastOutputSlice(), "\"cat\":\"cache\"") != null);
}

test "WASM validate surfaces budget and session enforces budget_exceeded canceling in-flight workers" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf_yaml =
        \\name: wasm-budget
        \\budget:
        \\  max_total_tokens: 50
        \\nodes:
        \\  - id: a
        \\    type: llm
        \\    with:
        \\      model: gpt-4o-mini
        \\      prompt: "first"
        \\  - id: b
        \\    type: llm
        \\    with:
        \\      model: gpt-4o-mini
        \\      prompt: "parallel"
        \\  - id: c
        \\    type: template
        \\    depends_on: [a]
        \\    with:
        \\      template: "after {{a}}"
    ;

    const caps = "[\"llm\"]";
    try testing.expectEqual(@as(u32, 1), dagobert_validate(wf_yaml.ptr, wf_yaml.len, caps.ptr, caps.len));
    const val = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expectEqual(@as(i64, 50), val.object.get("budget").?.object.get("max_total_tokens").?.integer);

    const opts = "{\"capabilities\":[\"llm\"],\"trace\":true}";
    const h = dagobert_session_new(wf_yaml.ptr, wf_yaml.len, opts.ptr, opts.len);
    try testing.expect(h != 0);
    defer dagobert_session_free(h);

    try testing.expectEqual(@as(u32, 1), dagobert_session_step(h));
    const step = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    const dispatch = step.object.get("dispatch").?.array.items;
    try testing.expectEqual(@as(usize, 2), dispatch.len);
    const req_a = dispatch[0].object.get("id").?.string;
    const req_b = dispatch[1].object.get("id").?.string;

    // Node `a` completes with 60 tokens (> 50), tripping budget while `b` is still in flight.
    const msg_a = try protocol.encodeServer(a, .{ .result = .{
        .id = req_a,
        .output = "done-a",
        .duration_ms = 10,
        .usage = .{ .model = "gpt-4o-mini", .input_tokens = 35, .output_tokens = 25 },
    } });
    try testing.expectEqual(@as(u32, 1), dagobert_session_complete(h, msg_a.ptr, msg_a.len));
    const comp = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(comp.object.get("done").?.bool);
    try testing.expectEqualStrings("max_total_tokens budget exceeded (60 > 50)", comp.object.get("budget_exceeded").?.string);
    const cancel_ids = comp.object.get("cancel_ids").?.array.items;
    try testing.expectEqual(@as(usize, 1), cancel_ids.len);
    try testing.expectEqualStrings(req_b, cancel_ids[0].string);

    try testing.expectEqual(@as(u32, 1), dagobert_session_report(h));
    const rep = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(!rep.object.get("succeeded").?.bool);
    try testing.expect(!rep.object.get("canceled").?.bool);
    try testing.expectEqualStrings("max_total_tokens budget exceeded (60 > 50)", rep.object.get("budget_exceeded").?.string);
    try testing.expectEqual(@as(i64, 1), rep.object.get("failed").?.integer); // aborted `b`
    try testing.expectEqual(@as(i64, 1), rep.object.get("skipped").?.integer); // unstarted `c`

    try testing.expectEqual(@as(u32, 1), dagobert_session_trace(h));
    try testing.expect(std.mem.indexOf(u8, lastOutputSlice(), "\"status\":\"budget_exceeded\"") != null);
}

test "WASM validates guard from references and executes recursive guard schema zero-hop" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. Rejects guard `from` missing from `depends_on`
    const bad_from_yaml =
        \\name: bad-guard-from
        \\nodes:
        \\  - id: a
        \\    type: template
        \\    with: { template: "{}" }
        \\  - id: b
        \\    type: template
        \\    with: { template: "{}" }
        \\  - id: g
        \\    type: guard
        \\    depends_on: [a]
        \\    with:
        \\      from: b
        \\      schema:
        \\        type: object
    ;
    try testing.expectEqual(@as(u32, 0), dagobert_validate(bad_from_yaml.ptr, bad_from_yaml.len, null, 0));
    try testing.expect(std.mem.indexOf(u8, lastOutputSlice(), "not in depends_on") != null);

    // 2. Rejects unknown JSON Schema keywords upfront
    const bad_kw_yaml =
        \\name: bad-guard-kw
        \\nodes:
        \\  - id: a
        \\    type: template
        \\    with: { template: "{}" }
        \\  - id: g
        \\    type: guard
        \\    depends_on: [a]
        \\    with:
        \\      schema:
        \\        type: object
        \\        $ref: "#/defs/x"
    ;
    try testing.expectEqual(@as(u32, 0), dagobert_validate(bad_kw_yaml.ptr, bad_kw_yaml.len, null, 0));
    try testing.expect(std.mem.indexOf(u8, lastOutputSlice(), "unknown schema keyword") != null);

    // 3. Evaluates recursive JSON Schema zero-hop inside WASM session
    const ok_yaml =
        \\name: wasm-guard-schema
        \\nodes:
        \\  - id: raw
        \\    type: template
        \\    with:
        \\      template: '{"answer":"yes","confidence":0.88}'
        \\  - id: checked
        \\    type: guard
        \\    depends_on: [raw]
        \\    with:
        \\      schema:
        \\        type: object
        \\        required: [answer, confidence]
        \\        additionalProperties: false
        \\        properties:
        \\          answer: { type: string, enum: [yes, no] }
        \\          confidence: { type: number, minimum: 0.5, maximum: 1.0 }
        \\outputs:
        \\  verdict:
        \\    node: checked
        \\    pointer: /answer
    ;
    const h = dagobert_session_new(ok_yaml.ptr, ok_yaml.len, null, 0);
    try testing.expect(h != 0);
    defer dagobert_session_free(h);
    try testing.expectEqual(@as(u32, 1), dagobert_session_step(h));
    try testing.expectEqual(@as(u32, 1), dagobert_session_report(h));
    const rep = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(rep.object.get("succeeded").?.bool);
    try testing.expectEqualStrings("yes", rep.object.get("outputs").?.object.get("verdict").?.string);
}

test "wasm executes zero-hop chunk into rank without workers" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const bad_ref_yaml =
        \\name: bad-chunk-ref
        \\nodes:
        \\  - id: c
        \\    type: chunk
        \\    with:
        \\      from: missing_doc
    ;
    try testing.expectEqual(@as(u32, 0), dagobert_validate(bad_ref_yaml.ptr, bad_ref_yaml.len, null, 0));
    try testing.expect(std.mem.indexOf(u8, lastOutputSlice(), "must be listed in depends_on") != null);

    const yaml_src =
        \\name: wasm-chunk-rank
        \\nodes:
        \\  - id: doc
        \\    type: template
        \\    with:
        \\      template: |
        \\        # Intro
        \\        Portable WebAssembly workflow engine.
        \\
        \\        # Guardrails
        \\        Recursive JSON Schema checks run zero-hop in WASM memory.
        \\  - id: chunks
        \\    type: chunk
        \\    depends_on: [doc]
        \\    with:
        \\      from: doc
        \\      strategy: markdown
        \\      max_chars: 90
        \\  - id: best
        \\    type: rank
        \\    depends_on: [chunks]
        \\    with:
        \\      metric: bm25
        \\      query: "recursive JSON Schema"
        \\      candidates_from: chunks
        \\      top_k: 1
        \\outputs:
        \\  top_heading:
        \\    node: best
        \\    pointer: /0/item/heading
        \\  top_id:
        \\    node: best
        \\    pointer: /0/id
    ;

    try testing.expectEqual(@as(u32, 1), dagobert_validate(yaml_src.ptr, yaml_src.len, null, 0));
    const h = dagobert_session_new(yaml_src.ptr, yaml_src.len, null, 0);
    try testing.expect(h != 0);
    defer dagobert_session_free(h);

    try testing.expectEqual(@as(u32, 1), dagobert_session_step(h));
    const step_res = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(step_res.object.get("done").?.bool);
    try testing.expectEqual(@as(usize, 0), step_res.object.get("dispatch").?.array.items.len);

    try testing.expectEqual(@as(u32, 1), dagobert_session_report(h));
    const rep = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(rep.object.get("succeeded").?.bool);
    const outs = rep.object.get("outputs").?.object;
    try testing.expectEqualStrings("Guardrails", outs.get("top_heading").?.string);
    try testing.expectEqualStrings("chunk-1", outs.get("top_id").?.string);
}

test "wasm executes zero-hop aggregate flatten, stats, and vote" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const bad_agg_yaml =
        \\name: bad-agg-no-deps
        \\nodes:
        \\  - id: agg
        \\    type: aggregate
        \\    with:
        \\      op: collect
    ;
    try testing.expectEqual(@as(u32, 0), dagobert_validate(bad_agg_yaml.ptr, bad_agg_yaml.len, null, 0));
    try testing.expect(std.mem.indexOf(u8, lastOutputSlice(), "depends_on") != null);

    const yaml_src =
        \\name: wasm-aggregate
        \\nodes:
        \\  - id: r1
        \\    type: template
        \\    with:
        \\      template: '[{"id":"d1","score":0.8},{"id":"d2","score":0.6}]'
        \\  - id: r2
        \\    type: template
        \\    with:
        \\      template: '[{"id":"d2","score":0.4},{"id":"d3","score":0.4}]'
        \\  - id: flat
        \\    type: aggregate
        \\    depends_on: [r1, r2]
        \\    with:
        \\      op: flatten
        \\      sources: [r1, r2]
        \\      dedupe_pointer: /id
        \\  - id: stats
        \\    type: aggregate
        \\    depends_on: [flat]
        \\    with:
        \\      op: stats
        \\      from: flat
        \\      value_pointer: /score
        \\  - id: j1
        \\    type: template
        \\    with: { template: "ship" }
        \\  - id: j2
        \\    type: template
        \\    with: { template: "ship" }
        \\  - id: j3
        \\    type: template
        \\    with: { template: "hold" }
        \\  - id: verdict
        \\    type: aggregate
        \\    depends_on: [j1, j2, j3]
        \\    with:
        \\      op: vote
        \\outputs:
        \\  unique_count:
        \\    node: stats
        \\    pointer: /count
        \\  mean_score:
        \\    node: stats
        \\    pointer: /mean
        \\  winner:
        \\    node: verdict
        \\    pointer: /winner
    ;

    try testing.expectEqual(@as(u32, 1), dagobert_validate(yaml_src.ptr, yaml_src.len, null, 0));
    const h = dagobert_session_new(yaml_src.ptr, yaml_src.len, null, 0);
    try testing.expect(h != 0);
    defer dagobert_session_free(h);

    try testing.expectEqual(@as(u32, 1), dagobert_session_step(h));
    try testing.expectEqual(@as(u32, 1), dagobert_session_report(h));
    const rep = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(rep.object.get("succeeded").?.bool);
    const outs = rep.object.get("outputs").?.object;
    try testing.expectEqualStrings("3", outs.get("unique_count").?.string);
    try testing.expectEqualStrings("0.6", outs.get("mean_score").?.string);
    try testing.expectEqualStrings("ship", outs.get("winner").?.string);
}

test "dagobert_eval runs mocked LLM + zero-hop chunk/rank/aggregate suite in json and text formats" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf_yaml =
        \\name: wasm-eval-rag
        \\budget:
        \\  max_total_tokens: 400
        \\inputs:
        \\  query:
        \\    type: string
        \\outputs:
        \\  answer:
        \\    node: synth
        \\    pointer: /answer
        \\    default: "no-match"
        \\  top_score:
        \\    node: stats
        \\    pointer: /max
        \\nodes:
        \\  - id: split
        \\    type: chunk
        \\    with:
        \\      text: "# Budgets\nToken budgets guard runs.\n\n# WASM\nPortable built-ins run zero-hop."
        \\      strategy: markdown
        \\      max_chars: 120
        \\  - id: lex
        \\    type: rank
        \\    depends_on: [split]
        \\    with:
        \\      metric: bm25
        \\      query: "{{inputs.query}}"
        \\      candidates_from: split
        \\      top_k: 2
        \\  - id: stats
        \\    type: aggregate
        \\    depends_on: [lex]
        \\    with:
        \\      op: stats
        \\      from: lex
        \\      value_pointer: /score
        \\  - id: synth
        \\    type: llm
        \\    cache: true
        \\    depends_on: [lex, stats]
        \\    when:
        \\      node: stats
        \\      pointer: /max
        \\      gt: 0.0
        \\    with:
        \\      provider: openai
        \\      model: gpt-4o-mini
        \\      prompt: "Answer {{inputs.query}} from {{lex}}"
    ;

    const passing_suite =
        \\name: rag-check
        \\share_cache: true
        \\cases:
        \\  - name: hit
        \\    inputs:
        \\      query: "Token budgets"
        \\    mocks:
        \\      synth:
        \\        output:
        \\          answer: "Budgets enforce hard caps."
        \\        usage:
        \\          model: gpt-4o-mini
        \\          input_tokens: 80
        \\          output_tokens: 20
        \\    expect:
        \\      succeeded: true
        \\      max_total_tokens: 100
        \\      outputs:
        \\        answer:
        \\          contains: "hard caps"
        \\        top_score:
        \\          gt: 0.0
        \\  - name: cached-hit
        \\    inputs:
        \\      query: "Token budgets"
        \\    mocks:
        \\      synth:
        \\        failure: "must not run on cache hit"
        \\    expect:
        \\      succeeded: true
        \\      max_total_tokens: 0
        \\      outputs:
        \\        answer: "Budgets enforce hard caps."
        \\  - name: miss-fallback
        \\    inputs:
        \\      query: "zzzz_unknown"
        \\    expect:
        \\      succeeded: true
        \\      node_status:
        \\        synth: skipped
        \\      outputs:
        \\        answer: "no-match"
    ;

    // Default (JSON) mode
    try testing.expectEqual(
        @as(u32, 1),
        dagobert_eval(wf_yaml.ptr, wf_yaml.len, passing_suite.ptr, passing_suite.len, null, 0),
    );
    const json_payload = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(json_payload.object.get("ok").?.bool);
    try testing.expectEqualStrings("json", json_payload.object.get("format").?.string);
    const rep = json_payload.object.get("report").?.object;
    try testing.expect(rep.get("passed").?.bool);
    try testing.expectEqual(@as(i64, 3), rep.get("total_cases").?.integer);
    try testing.expectEqual(@as(i64, 3), rep.get("passed_cases").?.integer);
    try testing.expectEqual(@as(i64, 0), rep.get("failed_cases").?.integer);

    // Text mode via options object
    const text_opts = "{\"format\":\"text\"}";
    try testing.expectEqual(
        @as(u32, 1),
        dagobert_eval(wf_yaml.ptr, wf_yaml.len, passing_suite.ptr, passing_suite.len, text_opts.ptr, text_opts.len),
    );
    const text_payload = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expectEqualStrings("text", text_payload.object.get("format").?.string);
    const text_out = text_payload.object.get("output").?.string;
    try testing.expect(std.mem.indexOf(u8, text_out, "[PASS] hit") != null);
    try testing.expect(std.mem.indexOf(u8, text_out, "result: PASS") != null);

    // Failing expectation returns ok=1 with report.passed=false
    const failing_suite =
        \\name: failing-rag
        \\cases:
        \\  - name: bad-expectation
        \\    inputs:
        \\      query: "Token budgets"
        \\    mocks:
        \\      synth:
        \\        output:
        \\          answer: "wrong"
        \\    expect:
        \\      outputs:
        \\        answer: "expected-something-else"
    ;
    try testing.expectEqual(
        @as(u32, 1),
        dagobert_eval(wf_yaml.ptr, wf_yaml.len, failing_suite.ptr, failing_suite.len, null, 0),
    );
    const fail_rep_payload = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(fail_rep_payload.object.get("ok").?.bool);
    const fail_rep = fail_rep_payload.object.get("report").?.object;
    try testing.expect(!fail_rep.get("passed").?.bool);
    try testing.expectEqual(@as(i64, 1), fail_rep.get("failed_cases").?.integer);
}

test "dagobert_eval reports malformed YAML, invalid UTF-8, bad options, and missing mocks via failJson" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const valid_wf =
        \\name: ext-wf
        \\nodes:
        \\  - id: ask
        \\    type: llm
        \\    with:
        \\      provider: openai
        \\      model: gpt-4o-mini
        \\      prompt: "hi"
    ;

    // Missing mock for external node `ask`
    const unmocked_suite =
        \\cases:
        \\  - name: missing-mock
        \\    expect:
        \\      succeeded: true
    ;
    try testing.expectEqual(
        @as(u32, 0),
        dagobert_eval(valid_wf.ptr, valid_wf.len, unmocked_suite.ptr, unmocked_suite.len, null, 0),
    );
    const err1 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(!err1.object.get("ok").?.bool);
    try testing.expect(std.mem.indexOf(u8, err1.object.get("error").?.string, "requires a \"mocks\" entry") != null);

    // Malformed suite YAML
    const bad_suite = "cases: [unclosed";
    try testing.expectEqual(
        @as(u32, 0),
        dagobert_eval(valid_wf.ptr, valid_wf.len, bad_suite.ptr, bad_suite.len, null, 0),
    );
    const err2 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(!err2.object.get("ok").?.bool);

    // Invalid UTF-8 bytes
    const bad_utf8 = [_]u8{ 0xff, 0xfe, 0xfd };
    try testing.expectEqual(
        @as(u32, 0),
        dagobert_eval(&bad_utf8, bad_utf8.len, unmocked_suite.ptr, unmocked_suite.len, null, 0),
    );
    const err3 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expectEqualStrings("workflow YAML is not valid UTF-8", err3.object.get("error").?.string);

    // Invalid format option
    const bad_opts = "{\"format\":\"xml\"}";
    try testing.expectEqual(
        @as(u32, 0),
        dagobert_eval(valid_wf.ptr, valid_wf.len, unmocked_suite.ptr, unmocked_suite.len, bad_opts.ptr, bad_opts.len),
    );
    const err4 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(std.mem.indexOf(u8, err4.object.get("error").?.string, "format") != null);
}

test "WASM session supports on_error fallback without poisoning cache and enforces budget.max_duration_ms" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf_yaml =
        \\name: wasm-resilient
        \\budget:
        \\  max_duration_ms: 500
        \\nodes:
        \\  - id: remote_fetch
        \\    type: http
        \\    cache: true
        \\    on_error:
        \\      policy: fallback
        \\      fallback:
        \\        status: degraded
        \\    with:
        \\      url: https://example.com/api
        \\  - id: check_guard
        \\    type: guard
        \\    depends_on: [remote_fetch]
        \\    cache: true
        \\    on_error:
        \\      policy: fallback
        \\      fallback: "guard-fallback"
        \\    with:
        \\      from: remote_fetch
        \\      contains: "live"
        \\  - id: final
        \\    type: template
        \\    depends_on: [check_guard]
        \\    with:
        \\      template: "FINAL={{check_guard}}"
        \\outputs:
        \\  result: final
    ;

    const caps = "[\"http\"]";
    try testing.expectEqual(@as(u32, 1), dagobert_validate(wf_yaml.ptr, wf_yaml.len, caps.ptr, caps.len));
    const val = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expectEqual(@as(i64, 500), val.object.get("budget").?.object.get("max_duration_ms").?.integer);
    try testing.expectEqualStrings("fallback", val.object.get("nodes").?.array.items[0].object.get("on_error").?.string);
    try testing.expectEqualStrings("fail", val.object.get("nodes").?.array.items[2].object.get("on_error").?.string);

    const opts = "{\"capabilities\":[\"http\"],\"cache\":true,\"trace\":true}";
    const handle = dagobert_session_new(wf_yaml.ptr, wf_yaml.len, opts.ptr, opts.len);
    try testing.expect(handle != 0);
    defer dagobert_session_free(handle);

    // Step 1 dispatches `remote_fetch`
    try testing.expectEqual(@as(u32, 1), dagobert_session_step(handle));
    const s1 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    const req_id = s1.object.get("dispatch").?.array.items[0].object.get("id").?.string;

    // Complete `remote_fetch` with failure within 100ms -> triggers fallback!
    const fail_msg = try std.fmt.allocPrint(a, "{{\"type\":\"result\",\"id\":\"{s}\",\"failure\":\"timeout\",\"duration_ms\":100}}", .{req_id});
    try testing.expectEqual(@as(u32, 1), dagobert_session_complete(handle, fail_msg.ptr, fail_msg.len));
    const c1 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expectEqualStrings("succeeded", c1.object.get("result").?.object.get("status").?.string);
    try testing.expect(c1.object.get("result").?.object.get("fallback_used").?.bool);

    // Step 2 runs local `check_guard` (fails "contains: live" -> triggers fallback) and `final`!
    try testing.expectEqual(@as(u32, 1), dagobert_session_step(handle));
    const s2 = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(s2.object.get("done").?.bool);

    // Neither fallback node poisoned the cache!
    try testing.expectEqual(@as(u32, 1), dagobert_session_cache(handle));
    const cache_out = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expectEqual(@as(usize, 0), cache_out.object.get("entries").?.array.items.len);

    // Final report shows fallbacks_used = 2 and output "FINAL=guard-fallback"
    try testing.expectEqual(@as(u32, 1), dagobert_session_report(handle));
    const rep = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(rep.object.get("succeeded").?.bool);
    try testing.expectEqual(@as(i64, 2), rep.object.get("fallbacks_used").?.integer);
    try testing.expectEqualStrings("FINAL=guard-fallback", rep.object.get("outputs").?.object.get("result").?.string);

    // Now test dagobert_session_note_elapsed exceeding max_duration_ms (500ms) while worker task is in-flight!
    const h2 = dagobert_session_new(wf_yaml.ptr, wf_yaml.len, opts.ptr, opts.len);
    try testing.expect(h2 != 0);
    defer dagobert_session_free(h2);
    try testing.expectEqual(@as(u32, 1), dagobert_session_step(h2));
    try testing.expectEqual(@as(u32, 1), dagobert_session_note_elapsed(h2, 505));
    const elapsed_res = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(elapsed_res.object.get("done").?.bool);
    try testing.expectEqual(@as(usize, 1), elapsed_res.object.get("cancel_ids").?.array.items.len);
    try testing.expect(std.mem.indexOf(u8, elapsed_res.object.get("budget_exceeded").?.string, "max_duration_ms budget exceeded") != null);
}

test "wasm executes zero-hop extract and map pipeline and rejects invalid references upfront" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Upfront reference check catches missing depends_on for `extract` / `map`.
    const bad_yaml =
        \\name: bad-map-ref
        \\nodes:
        \\  - id: raw
        \\    type: template
        \\    with:
        \\      template: "[]"
        \\  - id: mapped
        \\    type: map
        \\    with:
        \\      from: raw
    ;
    try testing.expectEqual(@as(u32, 0), dagobert_validate(bad_yaml.ptr, bad_yaml.len, null, 0));
    try testing.expect(std.mem.indexOf(u8, lastOutputSlice(), "depends_on") != null);

    const wf_yaml =
        \\name: wasm-extract-map
        \\inputs:
        \\  prefix: { type: string, default: "TASK" }
        \\nodes:
        \\  - id: raw_reply
        \\    type: template
        \\    with:
        \\      template: |
        \\        Conversational preamble with {noise}:
        \\        ```json
        \\        [
        \\          {"title":"Write docs","priority":2,"owner":"ada"},
        \\          {"title":"Ship WASM","priority":1,"owner":"bob"},
        \\          {"title":"Skip draft","priority":9,"owner":""}
        \\        ]
        \\        ```
        \\        ```sql
        \\        SELECT id FROM tasks;
        \\        ```
        \\  - id: sql_block
        \\    type: extract
        \\    depends_on: [raw_reply]
        \\    with:
        \\      from: raw_reply
        \\      mode: fenced
        \\      language: sql
        \\  - id: parsed_tasks
        \\    type: extract
        \\    depends_on: [raw_reply]
        \\    with:
        \\      from: raw_reply
        \\      mode: json
        \\  - id: active_tasks
        \\    type: map
        \\    depends_on: [parsed_tasks]
        \\    with:
        \\      from: parsed_tasks
        \\      where:
        \\        pointer: /owner
        \\        is_empty: false
        \\      sort_by:
        \\        pointer: /priority
        \\        order: asc
        \\      select:
        \\        title: /title
        \\        owner: /owner
        \\        priority: /priority
        \\  - id: summary
        \\    type: map
        \\    depends_on: [active_tasks]
        \\    with:
        \\      from: active_tasks
        \\      template: "{{inputs.prefix}}-{{index}}: {{item.title}} (@{{item.owner}})"
        \\      join_separator: " | "
        \\outputs:
        \\  summary: summary
        \\  sql: sql_block
    ;

    const empty_caps = "[]";
    try testing.expectEqual(@as(u32, 1), dagobert_validate(wf_yaml.ptr, wf_yaml.len, empty_caps.ptr, empty_caps.len));
    const val = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    // Both extract and map are portable local built-ins requiring zero external worker capabilities.
    for (val.object.get("nodes").?.array.items) |node_obj| {
        try testing.expectEqualStrings("local", node_obj.object.get("execution").?.string);
    }

    const handle = dagobert_session_new(wf_yaml.ptr, wf_yaml.len, null, 0);
    try testing.expect(handle != 0);
    defer dagobert_session_free(handle);

    // Zero-hop execution completes the entire 5-node DAG in a single step!
    try testing.expectEqual(@as(u32, 1), dagobert_session_step(handle));
    const step = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(step.object.get("done").?.bool);
    try testing.expectEqual(@as(usize, 0), step.object.get("dispatch").?.array.items.len);

    try testing.expectEqual(@as(u32, 1), dagobert_session_report(handle));
    const rep = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(rep.object.get("succeeded").?.bool);
    try testing.expectEqualStrings(
        "TASK-0: Ship WASM (@bob) | TASK-1: Write docs (@ada)",
        rep.object.get("outputs").?.object.get("summary").?.string,
    );
    try testing.expectEqualStrings(
        "SELECT id FROM tasks;",
        rep.object.get("outputs").?.object.get("sql").?.string,
    );
}

test "dagobert_eval supports defaults, matrix sweeps, simulated duration_ms, node_fallback, and filter" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf_yaml =
        \\name: wasm-matrix-eval
        \\budget:
        \\  max_duration_ms: 150
        \\outputs:
        \\  top_item:
        \\    node: pick_top
        \\    default: "DEADLINE"
        \\nodes:
        \\  - id: gen
        \\    type: llm
        \\    on_error:
        \\      policy: fallback
        \\      fallback: '[{"name":"Fallback","score":10}]'
        \\    with:
        \\      provider: openai
        \\      model: gpt-4o-mini
        \\      prompt: "list"
        \\  - id: raw_json
        \\    type: extract
        \\    depends_on: [gen]
        \\    with:
        \\      from: gen
        \\      mode: json
        \\  - id: pick_top
        \\    type: map
        \\    depends_on: [raw_json]
        \\    with:
        \\      from: raw_json
        \\      sort_by:
        \\        pointer: /score
        \\        order: desc
        \\      limit: 1
        \\      template: "{{item.name}}"
        \\      join_separator: ""
    ;

    const suite_yaml =
        \\name: wasm-matrix
        \\defaults:
        \\  expect:
        \\    succeeded: true
        \\    max_duration_ms: 100
        \\cases:
        \\  - name: item-sweep
        \\    matrix:
        \\      winner: ["One", "Two"]
        \\    mocks:
        \\      gen:
        \\        output: "Result:\n```json\n[{\"name\":\"{{matrix.winner}}\",\"score\":99},{\"name\":\"Other\",\"score\":1}]\n```"
        \\        duration_ms: 30
        \\    expect:
        \\      fallbacks_used: 0
        \\      node_fallback:
        \\        gen: false
        \\      outputs:
        \\        top_item: "{{matrix.winner}}"
        \\  - name: fallback-case
        \\    mocks:
        \\      gen:
        \\        failure: "502 bad gateway"
        \\        duration_ms: 25
        \\    expect:
        \\      fallbacks_used: 1
        \\      node_fallback:
        \\        gen: true
        \\      outputs:
        \\        top_item: "Fallback"
        \\  - name: deadline-case
        \\    mocks:
        \\      gen:
        \\        output: '[{"name":"Slow","score":1}]'
        \\        duration_ms: 250
        \\    expect:
        \\      succeeded: false
        \\      budget_exceeded: "max_duration_ms"
        \\      max_duration_ms: 300
    ;

    // Run full 4-case expanded suite
    try testing.expectEqual(
        @as(u32, 1),
        dagobert_eval(wf_yaml.ptr, wf_yaml.len, suite_yaml.ptr, suite_yaml.len, null, 0),
    );
    const full = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    const full_rep = full.object.get("report").?.object;
    try testing.expect(full_rep.get("passed").?.bool);
    try testing.expectEqual(@as(i64, 4), full_rep.get("total_cases").?.integer);
    try testing.expectEqual(@as(i64, 1), full_rep.get("fallbacks_used").?.integer);

    // Run with filter option selecting only `winner=Two`
    const filter_opts = "{\"format\":\"text\",\"filter\":\"winner=Two\"}";
    try testing.expectEqual(
        @as(u32, 1),
        dagobert_eval(wf_yaml.ptr, wf_yaml.len, suite_yaml.ptr, suite_yaml.len, filter_opts.ptr, filter_opts.len),
    );
    const filtered = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    const filt_rep = filtered.object.get("report").?.object;
    try testing.expect(filt_rep.get("passed").?.bool);
    try testing.expectEqual(@as(i64, 1), filt_rep.get("total_cases").?.integer);
    try testing.expectEqualStrings(
        "item-sweep [winner=Two]",
        filt_rep.get("cases").?.array.items[0].object.get("name").?.string,
    );

    // Reject non-string filter option
    const bad_filter = "{\"filter\":123}";
    try testing.expectEqual(
        @as(u32, 0),
        dagobert_eval(wf_yaml.ptr, wf_yaml.len, suite_yaml.ptr, suite_yaml.len, bad_filter.ptr, bad_filter.len),
    );
    const bad = try std.json.parseFromSliceLeaky(std.json.Value, a, lastOutputSlice(), .{});
    try testing.expect(std.mem.indexOf(u8, bad.object.get("error").?.string, "\"filter\" must be a string") != null);
}
