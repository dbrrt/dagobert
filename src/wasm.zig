//! WebAssembly C-ABI and linear-memory session interface for browser runtimes.
//!
//! Exposes instant client-side workflow validation, zero-hop in-WASM execution
//! for portable node types (`template`, `json`, `guard`), and step-driven
//! generation of worker `submit` / `cancel` frames for remote WebSocket or
//! local browser Web Workers.

const std = @import("std");
const builtin = @import("builtin");
const dag = @import("dag.zig");
const Executor = @import("Executor.zig");
const protocol = @import("protocol.zig");
const Scheduler = @import("Scheduler.zig");
const workflow = @import("workflow.zig");
const guard_exec = @import("executor/guard.zig");
const http_exec = @import("executor/http.zig");
const json_exec = @import("executor/json.zig");
const llm_exec = @import("executor/llm.zig");
const template_exec = @import("executor/template.zig");
const Allocator = std.mem.Allocator;

const wasm_gpa: Allocator = if (builtin.cpu.arch == .wasm32)
    std.heap.wasm_allocator
else
    std.heap.smp_allocator;

var output_buf: std.ArrayListUnmanaged(u8) = .empty;

const Session = struct {
    id: u32,
    arena: std.heap.ArenaAllocator,
    wf: workflow.Workflow,
    graph: dag.Graph,
    scheduler: Scheduler,
    local_mask: []bool,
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
        std.mem.eql(u8, node_type, "guard");
}

const BuiltinCheck = union(enum) {
    unknown,
    checked: ?[]const u8,
};

fn validateBuiltinConfig(arena: Allocator, node_type: []const u8, with: std.json.ObjectMap) Allocator.Error!BuiltinCheck {
    if (std.mem.eql(u8, node_type, "template")) return .{ .checked = try template_exec.validateConfig(arena, with) };
    if (std.mem.eql(u8, node_type, "json")) return .{ .checked = try json_exec.validateConfig(arena, with) };
    if (std.mem.eql(u8, node_type, "guard")) return .{ .checked = try guard_exec.validateConfig(arena, with) };
    if (std.mem.eql(u8, node_type, "http")) return .{ .checked = try http_exec.validateConfig(arena, with) };
    if (std.mem.eql(u8, node_type, "llm")) return .{ .checked = try llm_exec.validateConfig(arena, with) };
    if (std.mem.eql(u8, node_type, "shell")) return .{ .checked = try validateShellConfig(arena, with) };
    return .unknown;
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

    for (wf.nodes) |node| {
        const runs_local = isPortableBuiltin(node.type) and containsStr(local_types, node.type);
        switch (try validateBuiltinConfig(arena, node.type, node.with)) {
            .checked => |maybe_problem| {
                if (maybe_problem) |problem| {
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

const default_local_types: []const []const u8 = &.{ "template", "json", "guard" };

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
    const caps: ?[]const []const u8 = if (caps_ptr != null and caps_len > 0) blk: {
        const parsed = std.json.parseFromSliceLeaky(std.json.Value, a, caps_ptr.?[0..caps_len], .{}) catch {
            return failJson("capabilities must be valid JSON");
        };
        break :blk parseStringList(a, parsed, "capabilities", &diag) catch |err| switch (err) {
            error.InvalidInput => return failJson(diag),
            error.OutOfMemory => return failJson("out of memory"),
        };
    } else null;

    const wf = workflow.parse(a, yaml_ptr[0..yaml_len], &diag) catch |err| switch (err) {
        error.InvalidWorkflow => return failJson(diag),
        error.OutOfMemory => return failJson("out of memory"),
    };
    const graph = validateWorkflowForWasm(a, wf, caps, default_local_types, &diag) catch |err| switch (err) {
        error.InvalidWorkflow => return failJson(diag),
        error.OutOfMemory => return failJson("out of memory"),
    };

    const NodeSummary = struct {
        id: []const u8,
        type: []const u8,
        depends_on: []const []const u8,
        execution: []const u8,
    };
    const summaries = a.alloc(NodeSummary, wf.nodes.len) catch return failJson("out of memory");
    for (wf.nodes, summaries) |n, *s| {
        s.* = .{
            .id = n.id,
            .type = n.type,
            .depends_on = n.depends_on,
            .execution = if (isPortableBuiltin(n.type)) "local" else "worker",
        };
    }
    const order = a.alloc([]const u8, graph.order.len) catch return failJson("out of memory");
    for (graph.order, order) |idx, *id| id.* = wf.nodes[idx].id;

    return okJson(a, .{
        .ok = true,
        .name = wf.name,
        .nodes = summaries,
        .order = order,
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
    errdefer session_arena.deinit();
    const a = session_arena.allocator();

    var diag: []const u8 = "";
    var concurrency: usize = 4;
    var worker_caps: ?[]const []const u8 = null;
    var local_types: []const []const u8 = default_local_types;
    var resume_results: []const Scheduler.Result = &.{};

    if (opts_ptr != null and opts_len > 0) {
        const parsed = std.json.parseFromSliceLeaky(std.json.Value, a, opts_ptr.?[0..opts_len], .{}) catch {
            session_arena.deinit();
            return failJson("options must be valid JSON");
        };
        if (parsed != .object) {
            session_arena.deinit();
            return failJson("options must be a JSON object");
        }
        const obj = parsed.object;
        for (obj.keys()) |key| {
            if (std.mem.eql(u8, key, "concurrency")) {
                const v = obj.get(key).?;
                if (v != .integer or v.integer <= 0) {
                    session_arena.deinit();
                    return failJson("\"concurrency\" must be a positive integer");
                }
                concurrency = @intCast(v.integer);
            } else if (std.mem.eql(u8, key, "capabilities")) {
                const v = obj.get(key).?;
                if (v != .null) {
                    worker_caps = parseStringList(a, v, "capabilities", &diag) catch {
                        const err_copy = wasm_gpa.dupe(u8, diag) catch "invalid capabilities";
                        defer if (err_copy.ptr != "invalid capabilities".ptr) wasm_gpa.free(err_copy);
                        session_arena.deinit();
                        return failJson(err_copy);
                    };
                }
            } else if (std.mem.eql(u8, key, "local_types")) {
                const v = obj.get(key).?;
                local_types = parseStringList(a, v, "local_types", &diag) catch {
                    const err_copy = wasm_gpa.dupe(u8, diag) catch "invalid local_types";
                    defer if (err_copy.ptr != "invalid local_types".ptr) wasm_gpa.free(err_copy);
                    session_arena.deinit();
                    return failJson(err_copy);
                };
            } else if (std.mem.eql(u8, key, "resume_from")) {
                const v = obj.get(key).?;
                if (v != .null) {
                    const raw_cp = std.json.Stringify.valueAlloc(a, v, .{}) catch {
                        session_arena.deinit();
                        return failJson("out of memory");
                    };
                    resume_results = Scheduler.parseCheckpoint(a, raw_cp, &diag) catch {
                        const err_copy = wasm_gpa.dupe(u8, diag) catch "invalid checkpoint";
                        defer if (err_copy.ptr != "invalid checkpoint".ptr) wasm_gpa.free(err_copy);
                        session_arena.deinit();
                        return failJson(err_copy);
                    };
                }
            } else {
                const msg = std.fmt.allocPrint(wasm_gpa, "unknown session option \"{s}\"", .{key}) catch {
                    session_arena.deinit();
                    return failJson("unknown session option");
                };
                defer wasm_gpa.free(msg);
                session_arena.deinit();
                return failJson(msg);
            }
        }
    }

    const wf = workflow.parse(a, yaml_ptr[0..yaml_len], &diag) catch |err| switch (err) {
        error.InvalidWorkflow => {
            const copy = wasm_gpa.dupe(u8, diag) catch "invalid workflow";
            defer if (copy.ptr != "invalid workflow".ptr) wasm_gpa.free(copy);
            session_arena.deinit();
            return failJson(copy);
        },
        error.OutOfMemory => {
            session_arena.deinit();
            return failJson("out of memory");
        },
    };

    const graph = validateWorkflowForWasm(a, wf, worker_caps, local_types, &diag) catch |err| switch (err) {
        error.InvalidWorkflow => {
            const copy = wasm_gpa.dupe(u8, diag) catch "invalid workflow";
            defer if (copy.ptr != "invalid workflow".ptr) wasm_gpa.free(copy);
            session_arena.deinit();
            return failJson(copy);
        },
        error.OutOfMemory => {
            session_arena.deinit();
            return failJson("out of memory");
        },
    };

    var sched = Scheduler.init(a, wf, graph, concurrency) catch {
        session_arena.deinit();
        return failJson("out of memory");
    };
    if (resume_results.len > 0) {
        sched.resumeFrom(a, resume_results, &diag) catch |err| switch (err) {
            error.InvalidCheckpoint => {
                const copy = wasm_gpa.dupe(u8, diag) catch "invalid checkpoint";
                defer if (copy.ptr != "invalid checkpoint".ptr) wasm_gpa.free(copy);
                session_arena.deinit();
                return failJson(copy);
            },
            error.OutOfMemory => {
                session_arena.deinit();
                return failJson("out of memory");
            },
        };
    }

    const local_mask = a.alloc(bool, wf.nodes.len) catch {
        session_arena.deinit();
        return failJson("out of memory");
    };
    for (wf.nodes, local_mask) |n, *flag| {
        flag.* = isPortableBuiltin(n.type) and containsStr(local_types, n.type);
    }

    const handle = next_session_id;
    next_session_id +%= 1;
    if (next_session_id == 0) next_session_id = 1;

    const sess = wasm_gpa.create(Session) catch {
        session_arena.deinit();
        return failJson("out of memory");
    };
    sess.* = .{
        .id = handle,
        .arena = session_arena,
        .wf = wf,
        .graph = graph,
        .scheduler = sched,
        .local_mask = local_mask,
    };
    sessions.put(wasm_gpa, handle, sess) catch {
        sess.arena.deinit();
        wasm_gpa.destroy(sess);
        return failJson("out of memory");
    };

    _ = okJson(sess.arena.allocator(), .{
        .ok = true,
        .session = handle,
        .name = wf.name,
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
    var dispatch_raw: std.ArrayList(std.json.Value) = .empty;

    while (sess.scheduler.next(a) catch return failJson("out of memory")) |job| {
        if (sess.local_mask[job.index]) {
            const outcome = evalPortable(a, job.node.type, .{
                .node_id = job.node.id,
                .with = job.node.with,
                .inputs = job.inputs,
            }) catch return failJson("out of memory");
            const res = sess.scheduler.complete(a, job.index, outcome) catch return failJson("out of memory");
            local_completed.append(sa, res) catch return failJson("out of memory");
            continue;
        }

        const req_id = std.fmt.allocPrint(sa, "{d}-{d}", .{ sess.id, job.index }) catch return failJson("out of memory");
        const encoded = protocol.encodeClient(sa, .{ .submit = .{
            .id = req_id,
            .node_id = job.node.id,
            .node_type = job.node.type,
            .with = job.node.with,
            .inputs = job.inputs,
        } }) catch return failJson("out of memory");
        const as_val = std.json.parseFromSliceLeaky(std.json.Value, sa, encoded, .{}) catch return failJson("out of memory");
        dispatch_raw.append(sa, as_val) catch return failJson("out of memory");
    }

    return okJson(sa, .{
        .ok = true,
        .done = sess.scheduler.isDone(),
        .running = sess.scheduler.running,
        .local_completed = local_completed.items,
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

    const completed = sess.scheduler.complete(a, index, .{
        .output = payload.output,
        .failure = payload.failure,
        .usage = payload.usage,
    }) catch return failJson("out of memory");

    var scratch: std.heap.ArenaAllocator = .init(wasm_gpa);
    defer scratch.deinit();
    return okJson(scratch.allocator(), .{
        .ok = true,
        .result = completed,
        .done = sess.scheduler.isDone(),
        .running = sess.scheduler.running,
    });
}

/// Cancels the session, aborts all in-flight worker tasks, and returns the list
/// of active request IDs so the browser host can transmit `cancel` frames.
pub export fn dagobert_session_cancel(handle: u32) u32 {
    const sess = sessions.get(handle) orelse return failJson("unknown session handle");

    var scratch: std.heap.ArenaAllocator = .init(wasm_gpa);
    defer scratch.deinit();
    const sa = scratch.allocator();

    const active = sess.scheduler.activeIndices(sa) catch return failJson("out of memory");
    const cancel_ids = sa.alloc([]const u8, active.len) catch return failJson("out of memory");
    for (active, cancel_ids) |idx, *id| {
        id.* = std.fmt.allocPrint(sa, "{d}-{d}", .{ sess.id, idx }) catch return failJson("out of memory");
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

/// Finalizes and returns the complete topological workflow report.
pub export fn dagobert_session_report(handle: u32) u32 {
    const sess = sessions.get(handle) orelse return failJson("unknown session handle");
    if (sess.scheduler.running > 0) return failJson("cannot finalize report while tasks are still running");

    var scratch: std.heap.ArenaAllocator = .init(wasm_gpa);
    defer scratch.deinit();
    const sa = scratch.allocator();

    const report = sess.scheduler.finish(sess.arena.allocator()) catch return failJson("out of memory");
    return okJson(sa, .{
        .ok = true,
        .succeeded = report.succeeded(),
        .failed = report.failed,
        .skipped = report.skipped,
        .canceled = report.canceled,
        .total_input_tokens = report.total_input_tokens,
        .total_output_tokens = report.total_output_tokens,
        .results = report.results,
    });
}

pub export fn dagobert_session_free(handle: u32) void {
    if (sessions.fetchRemove(handle)) |kv| {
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
