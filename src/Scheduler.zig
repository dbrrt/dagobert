//! Deterministic, sans-I/O DAG execution state machine.
//!
//! Owns all scheduling state for one workflow run without spawning threads or
//! performing I/O, so the exact same logic drives both `Engine.run` (via
//! `std.Io`) and browser WASM sessions (via host event callbacks).

const std = @import("std");
const dag = @import("dag.zig");
const Executor = @import("Executor.zig");
const workflow = @import("workflow.zig");
const Allocator = std.mem.Allocator;

const Scheduler = @This();

pub const Status = enum {
    succeeded,
    failed,
    /// Never started: a dependency did not succeed, or the run was canceled.
    skipped,
};

/// The outcome of one node. All strings are valid UTF-8.
pub const Result = struct {
    node: []const u8,
    status: Status,
    output: []const u8 = "",
    @"error": []const u8 = "",
    usage: Executor.Usage = .{},
    attempts: u32 = 0,
    cached: bool = false,
    fallback_used: bool = false,

    /// Omits empty output, error, usage, single-attempt count, and false cached/fallback_used fields.
    pub fn jsonStringify(r: Result, jw: anytype) !void {
        try jw.beginObject();
        try jw.objectField("node");
        try jw.write(r.node);
        try jw.objectField("status");
        try jw.write(r.status);
        if (r.output.len > 0) {
            try jw.objectField("output");
            try jw.write(r.output);
        }
        if (r.@"error".len > 0) {
            try jw.objectField("error");
            try jw.write(r.@"error");
        }
        if (!r.usage.isEmpty()) {
            try jw.objectField("usage");
            try jw.write(r.usage);
        }
        if (r.attempts > 1) {
            try jw.objectField("attempts");
            try jw.write(r.attempts);
        }
        if (r.cached) {
            try jw.objectField("cached");
            try jw.write(true);
        }
        if (r.fallback_used) {
            try jw.objectField("fallback_used");
            try jw.write(true);
        }
        try jw.endObject();
    }
};

pub const NamedOutput = struct {
    name: []const u8,
    value: []const u8,
};

pub const SkipKind = enum {
    none,
    /// Skipped because a `when` predicate evaluated false (or upstream branch did).
    condition,
    /// Skipped because an upstream dependency failed, or the run was canceled.
    dependency,
};

pub const SkipEvent = struct {
    index: usize,
    node: []const u8,
    reason: []const u8,
};

pub const Report = struct {
    /// In topological order.
    results: []const Result,
    /// Resolved workflow-level `outputs` projections in declaration order.
    outputs: []const NamedOutput = &.{},
    failed: usize = 0,
    skipped: usize = 0,
    condition_skipped: usize = 0,
    cached: usize = 0,
    fallbacks_used: usize = 0,
    canceled: bool = false,
    budget_exceeded: ?[]const u8 = null,
    total_input_tokens: u64 = 0,
    total_output_tokens: u64 = 0,
    elapsed_ms: u64 = 0,

    pub fn succeeded(r: Report) bool {
        return r.failed == 0 and r.skipped == r.condition_skipped and !r.canceled and r.budget_exceeded == null;
    }
};

/// One ready node popped from `next`, along with its sorted upstream inputs.
pub const Job = struct {
    index: usize,
    node: workflow.Node,
    inputs: []const Executor.Input,
    workflow_inputs: []const Executor.Input = &.{},
    attempt: u32 = 1,
};

/// Describes a failed attempt that is eligible for a delayed or immediate retry.
pub const RetrySchedule = struct {
    index: usize,
    node: []const u8,
    attempt: u32,
    max_attempts: u32,
    delay_ms: u64,
    reason: []const u8,
};

/// Result of completing one node execution attempt.
pub const Completion = union(enum) {
    finished: Result,
    retry: RetrySchedule,
};

wf: workflow.Workflow,
graph: dag.Graph,
concurrency: usize,
workflow_inputs: []const Executor.Input = &.{},
results: []?Result,
skip_kind: []SkipKind,
in_flight: []bool,
retry_waiting: []bool,
attempts: []u32,
accum_input_tokens: []?u64,
accum_output_tokens: []?u64,
last_model: [][]const u8,
node_finish_ms: []u64,
retry_ready_ms: []?u64,
waiting: []usize,
ready: std.ArrayList(usize),
next_ready: usize = 0,
skipped_events: std.ArrayList(SkipEvent),
next_skip_event: usize = 0,
running: usize = 0,
pending_retries: usize = 0,
canceled: bool = false,
spent_input_tokens: u64 = 0,
spent_output_tokens: u64 = 0,
elapsed_ms: u64 = 0,
budget_exceeded: ?[]const u8 = null,

pub fn init(
    arena: Allocator,
    wf: workflow.Workflow,
    graph: dag.Graph,
    concurrency: usize,
) Allocator.Error!Scheduler {
    return initWithInputs(arena, wf, graph, concurrency, &.{});
}

pub fn initWithInputs(
    arena: Allocator,
    wf: workflow.Workflow,
    graph: dag.Graph,
    concurrency: usize,
    workflow_inputs: []const Executor.Input,
) Allocator.Error!Scheduler {
    std.debug.assert(concurrency > 0);
    const n = wf.nodes.len;
    const results = try arena.alloc(?Result, n);
    @memset(results, null);
    const skip_kind = try arena.alloc(SkipKind, n);
    @memset(skip_kind, .none);
    const in_flight = try arena.alloc(bool, n);
    @memset(in_flight, false);
    const retry_waiting = try arena.alloc(bool, n);
    @memset(retry_waiting, false);
    const attempts = try arena.alloc(u32, n);
    @memset(attempts, 0);
    const accum_in = try arena.alloc(?u64, n);
    @memset(accum_in, null);
    const accum_out = try arena.alloc(?u64, n);
    @memset(accum_out, null);
    const last_model = try arena.alloc([]const u8, n);
    @memset(last_model, "");
    const node_finish_ms = try arena.alloc(u64, n);
    @memset(node_finish_ms, 0);
    const retry_ready_ms = try arena.alloc(?u64, n);
    @memset(retry_ready_ms, null);
    const waiting = try arena.alloc(usize, n);
    const ready: std.ArrayList(usize) = try .initCapacity(arena, n);
    const skipped_events: std.ArrayList(SkipEvent) = try .initCapacity(arena, n);
    for (graph.dependencies, waiting) |deps, *count| {
        count.* = deps.len;
    }
    var sched: Scheduler = .{
        .wf = wf,
        .graph = graph,
        .concurrency = concurrency,
        .workflow_inputs = workflow_inputs,
        .results = results,
        .skip_kind = skip_kind,
        .in_flight = in_flight,
        .retry_waiting = retry_waiting,
        .attempts = attempts,
        .accum_input_tokens = accum_in,
        .accum_output_tokens = accum_out,
        .last_model = last_model,
        .node_finish_ms = node_finish_ms,
        .retry_ready_ms = retry_ready_ms,
        .waiting = waiting,
        .ready = ready,
        .skipped_events = skipped_events,
    };
    for (graph.dependencies, 0..) |deps, i| {
        if (deps.len == 0 and sched.results[i] == null) {
            try sched.settleNode(arena, i);
        }
    }
    return sched;
}

/// Pops the next condition-skipped node event (in deterministic settlement order)
/// so callers (`Engine.run` or WASM sessions) can log or emit events.
pub fn takeSkipped(s: *Scheduler) ?SkipEvent {
    if (s.next_skip_event >= s.skipped_events.items.len) return null;
    const ev = s.skipped_events.items[s.next_skip_event];
    s.next_skip_event += 1;
    return ev;
}

/// Seeds already-succeeded nodes from a previous checkpoint before any node has
/// started. Failed or skipped entries in `prior` are ignored so they can run
/// again. Rejects unknown/duplicate node IDs or causally impossible states.
pub fn resumeFrom(
    s: *Scheduler,
    arena: Allocator,
    prior: []const Result,
    diag: *[]const u8,
) error{ InvalidCheckpoint, OutOfMemory }!void {
    std.debug.assert(s.running == 0 and s.next_ready == 0);
    var index_of: std.StringHashMapUnmanaged(usize) = .empty;
    for (s.wf.nodes, 0..) |node, i| try index_of.put(arena, node.id, i);

    var seen = try arena.alloc(bool, s.wf.nodes.len);
    @memset(seen, false);
    const seeded = try arena.alloc(?Result, s.wf.nodes.len);
    @memset(seeded, null);

    for (prior) |entry| {
        const idx = index_of.get(entry.node) orelse {
            diag.* = try std.fmt.allocPrint(arena, "checkpoint references unknown node \"{s}\"", .{entry.node});
            return error.InvalidCheckpoint;
        };
        if (seen[idx]) {
            diag.* = try std.fmt.allocPrint(arena, "checkpoint lists node \"{s}\" more than once", .{entry.node});
            return error.InvalidCheckpoint;
        }
        seen[idx] = true;
        if (entry.status == .succeeded) {
            seeded[idx] = .{
                .node = s.wf.nodes[idx].id,
                .status = .succeeded,
                .output = try toUtf8(arena, entry.output),
                .@"error" = if (entry.fallback_used) try toUtf8(arena, entry.@"error") else "",
                .usage = .{
                    .model = try toUtf8(arena, entry.usage.model),
                    .input_tokens = entry.usage.input_tokens,
                    .output_tokens = entry.usage.output_tokens,
                },
                .attempts = if (entry.cached) 0 else if (entry.attempts > 0) entry.attempts else 1,
                .cached = entry.cached,
                .fallback_used = entry.fallback_used,
            };
        }
    }

    for (s.graph.order) |idx| {
        if (seeded[idx] == null) continue;
        const deps = s.graph.dependencies[idx];
        switch (s.wf.nodes[idx].join) {
            .all => {
                for (deps) |dep| {
                    if (seeded[dep] == null) {
                        diag.* = try std.fmt.allocPrint(
                            arena,
                            "checkpoint marks node \"{s}\" succeeded, but its dependency \"{s}\" did not succeed",
                            .{ s.wf.nodes[idx].id, s.wf.nodes[dep].id },
                        );
                        return error.InvalidCheckpoint;
                    }
                }
            },
            .any => {
                if (deps.len > 0) {
                    var any_ok = false;
                    for (deps) |dep| {
                        if (seeded[dep] != null) {
                            any_ok = true;
                            break;
                        }
                    }
                    if (!any_ok) {
                        diag.* = try std.fmt.allocPrint(
                            arena,
                            "checkpoint marks join:any node \"{s}\" succeeded, but none of its dependencies succeeded",
                            .{s.wf.nodes[idx].id},
                        );
                        return error.InvalidCheckpoint;
                    }
                }
            },
        }
    }

    @memcpy(s.results, seeded);
    @memset(s.skip_kind, .none);
    s.ready.clearRetainingCapacity();
    s.next_ready = 0;
    s.skipped_events.clearRetainingCapacity();
    s.next_skip_event = 0;
    s.spent_input_tokens = 0;
    s.spent_output_tokens = 0;
    s.budget_exceeded = null;
    for (seeded) |maybe_res| {
        if (maybe_res) |res| {
            if (!res.cached) {
                if (res.usage.input_tokens) |n| s.spent_input_tokens +|= n;
                if (res.usage.output_tokens) |n| s.spent_output_tokens +|= n;
            }
        }
    }
    try s.checkBudget(arena);
    if (s.budget_exceeded != null) return;

    var initial: std.ArrayList(usize) = .empty;
    for (s.graph.dependencies, s.waiting, 0..) |deps, *count, i| {
        if (s.results[i] != null) {
            count.* = 0;
            continue;
        }
        var pending: usize = 0;
        for (deps) |dep| {
            if (s.results[dep] == null) pending += 1;
        }
        count.* = pending;
        if (pending == 0) try initial.append(arena, i);
    }
    for (initial.items) |idx| {
        if (s.results[idx] == null and s.waiting[idx] == 0) {
            try s.settleNode(arena, idx);
        }
    }
}

/// Returns the next ready node if concurrency allows and the run is neither canceled nor over budget.
pub fn next(s: *Scheduler, arena: Allocator) Allocator.Error!?Job {
    if (s.canceled or s.budget_exceeded != null or s.running >= s.concurrency or s.next_ready >= s.ready.items.len) return null;
    const index = s.ready.items[s.next_ready];
    s.next_ready += 1;

    const deps = s.graph.dependencies[index];
    var succeeded_deps: usize = 0;
    for (deps) |dep| {
        if (s.results[dep]) |res| {
            if (res.status == .succeeded) succeeded_deps += 1;
        }
    }
    const inputs = try arena.alloc(Executor.Input, succeeded_deps);
    var pos: usize = 0;
    for (deps) |dep| {
        if (s.results[dep]) |res| {
            if (res.status == .succeeded) {
                inputs[pos] = .{ .node = s.wf.nodes[dep].id, .output = res.output };
                pos += 1;
            }
        }
    }
    std.mem.sort(Executor.Input, inputs, {}, inputLessThan);

    s.attempts[index] += 1;
    s.in_flight[index] = true;
    s.running += 1;
    return .{
        .index = index,
        .node = s.wf.nodes[index],
        .inputs = inputs,
        .workflow_inputs = s.workflow_inputs,
        .attempt = s.attempts[index],
    };
}

/// Records the outcome of an in-flight node, either scheduling a retry (if
/// configured and attempts remain) or finalizing the node and unlocking ready
/// dependents.
pub fn completeOutcome(
    s: *Scheduler,
    arena: Allocator,
    index: usize,
    raw: Executor.Outcome,
) Allocator.Error!Completion {
    std.debug.assert(s.in_flight[index]);
    s.in_flight[index] = false;
    s.running -= 1;

    const node_id = s.wf.nodes[index].id;
    const output = try toUtf8(arena, raw.output);
    const model = try toUtf8(arena, raw.usage.model);
    if (model.len > 0) s.last_model[index] = model;
    if (raw.usage.input_tokens) |in_tok| {
        s.accum_input_tokens[index] = (s.accum_input_tokens[index] orelse 0) + in_tok;
        s.spent_input_tokens +|= in_tok;
    }
    if (raw.usage.output_tokens) |out_tok| {
        s.accum_output_tokens[index] = (s.accum_output_tokens[index] orelse 0) + out_tok;
        s.spent_output_tokens +|= out_tok;
    }
    try s.checkBudget(arena);

    const usage: Executor.Usage = .{
        .model = s.last_model[index],
        .input_tokens = s.accum_input_tokens[index],
        .output_tokens = s.accum_output_tokens[index],
    };
    const attempt = s.attempts[index];

    if (raw.failure) |text| {
        const reason = try toUtf8(arena, text);
        const result: Result = .{
            .node = node_id,
            .status = .failed,
            .output = output,
            .@"error" = reason,
            .usage = usage,
            .attempts = attempt,
        };
        s.results[index] = result;

        const policy = s.wf.nodes[index].retry;
        const max_attempts = @max(@as(u32, 1), policy.max_attempts);
        if (!s.canceled and s.budget_exceeded == null and attempt < max_attempts) {
            const shift: u6 = @intCast(@min(attempt - 1, 62));
            const scaled = policy.backoff_ms *| (@as(u64, 1) << shift);
            const delay_ms = if (policy.max_backoff_ms) |cap| @min(scaled, cap) else scaled;
            s.retry_waiting[index] = true;
            s.pending_retries += 1;
            return .{ .retry = .{
                .index = index,
                .node = node_id,
                .attempt = attempt + 1,
                .max_attempts = max_attempts,
                .delay_ms = delay_ms,
                .reason = reason,
            } };
        }
        if (!s.canceled and s.budget_exceeded == null) {
            switch (s.wf.nodes[index].on_error) {
                .fail => {},
                .fallback => |fb_raw| {
                    const fb_output = try toUtf8(arena, fb_raw);
                    const recovered: Result = .{
                        .node = node_id,
                        .status = .succeeded,
                        .output = fb_output,
                        .@"error" = reason,
                        .usage = usage,
                        .attempts = attempt,
                        .fallback_used = true,
                    };
                    s.results[index] = recovered;
                    try s.notifyDependents(arena, index);
                    return .{ .finished = recovered };
                },
            }
            try s.notifyDependents(arena, index);
        }
        return .{ .finished = result };
    }

    const result: Result = .{
        .node = node_id,
        .status = .succeeded,
        .output = output,
        .usage = usage,
        .attempts = attempt,
    };
    s.results[index] = result;
    if (!s.canceled and s.budget_exceeded == null) {
        try s.notifyDependents(arena, index);
    }
    return .{ .finished = result };
}

/// Completes a ready node immediately from a content-addressed cache hit without
/// recording newly billed token counts or execution attempts.
pub fn completeCached(
    s: *Scheduler,
    arena: Allocator,
    index: usize,
    cached_output: []const u8,
    cached_model: []const u8,
) Allocator.Error!Result {
    std.debug.assert(s.in_flight[index]);
    s.in_flight[index] = false;
    s.running -= 1;
    if (s.attempts[index] > 0) s.attempts[index] -= 1;

    const valid_output = try toUtf8(arena, cached_output);
    const output = if (valid_output.len > 0) try arena.dupe(u8, valid_output) else "";
    const valid_model = try toUtf8(arena, cached_model);
    const model = if (valid_model.len > 0) try arena.dupe(u8, valid_model) else "";
    if (model.len > 0) s.last_model[index] = model;

    const result: Result = .{
        .node = s.wf.nodes[index].id,
        .status = .succeeded,
        .output = output,
        .usage = .{ .model = model },
        .attempts = 0,
        .cached = true,
    };
    s.node_finish_ms[index] = s.depFinishMs(index);
    s.results[index] = result;
    if (!s.canceled and s.budget_exceeded == null) {
        try s.notifyDependents(arena, index);
    }
    return result;
}

/// Convenience wrapper over `completeOutcome` that immediately releases any
/// retry onto the ready queue (useful for synchronous sans-timer callers).
pub fn complete(
    s: *Scheduler,
    arena: Allocator,
    index: usize,
    raw: Executor.Outcome,
) Allocator.Error!Result {
    switch (try s.completeOutcome(arena, index, raw)) {
        .finished => |res| return res,
        .retry => |r| {
            _ = try s.releaseRetry(arena, r.index);
            return s.results[index] orelse .{
                .node = r.node,
                .status = .failed,
                .@"error" = r.reason,
                .attempts = r.attempt - 1,
            };
        },
    }
}

/// Moves a retry-waiting node back onto the ready queue once its backoff timer
/// expires. Returns false if the run was canceled or over budget while waiting.
pub fn releaseRetry(s: *Scheduler, arena: Allocator, index: usize) Allocator.Error!bool {
    if (s.canceled or s.budget_exceeded != null or index >= s.retry_waiting.len or !s.retry_waiting[index]) return false;
    s.retry_waiting[index] = false;
    s.pending_retries -= 1;
    s.results[index] = null;
    try s.ready.append(arena, index);
    return true;
}

/// Marks the run canceled; no further jobs or retries will be yielded.
pub fn cancel(s: *Scheduler) void {
    s.canceled = true;
    for (s.retry_waiting) |*w| w.* = false;
    s.pending_retries = 0;
}

/// Terminates remaining in-flight worker nodes as `"canceled"` without setting
/// `s.canceled` (for budget-exceeded halts in WASM host sessions).
pub fn abortInFlightTasks(s: *Scheduler) void {
    for (s.retry_waiting) |*w| w.* = false;
    s.pending_retries = 0;
    for (s.in_flight, 0..) |*active, i| {
        if (!active.*) continue;
        active.* = false;
        s.running -= 1;
        s.results[i] = .{
            .node = s.wf.nodes[i].id,
            .status = .failed,
            .@"error" = "canceled",
            .usage = .{
                .model = s.last_model[i],
                .input_tokens = s.accum_input_tokens[i],
                .output_tokens = s.accum_output_tokens[i],
            },
            .attempts = s.attempts[i],
        };
    }
}

/// Fails all remaining in-flight nodes as `"canceled"`, for host environments
/// (such as WASM) where an external abort immediately terminates worker tasks.
pub fn abortInFlight(s: *Scheduler) void {
    s.cancel();
    s.abortInFlightTasks();
}

/// Returns indices of currently running nodes.
pub fn activeIndices(s: *const Scheduler, arena: Allocator) Allocator.Error![]const usize {
    const out = try arena.alloc(usize, s.running);
    var pos: usize = 0;
    for (s.in_flight, 0..) |active, i| {
        if (active) {
            out[pos] = i;
            pos += 1;
        }
    }
    return out;
}

/// True when no tasks are running, no retries are pending, and no further tasks can start.
pub fn isDone(s: *const Scheduler) bool {
    if (s.running > 0) return false;
    if (s.canceled or s.budget_exceeded != null) return true;
    return s.pending_retries == 0 and s.next_ready >= s.ready.items.len;
}

/// Updates monotonic workflow elapsed milliseconds and checks `budget.max_duration_ms`.
pub fn noteElapsedMs(s: *Scheduler, arena: Allocator, elapsed_ms: u64) Allocator.Error!void {
    if (elapsed_ms > s.elapsed_ms) s.elapsed_ms = elapsed_ms;
    try s.checkBudget(arena);
}

/// Returns the maximum simulated finish timestamp across succeeded direct dependencies of `index`.
pub fn depFinishMs(s: *const Scheduler, index: usize) u64 {
    var max_ms: u64 = 0;
    for (s.graph.dependencies[index]) |dep| {
        if (s.results[dep]) |res| {
            if (res.status == .succeeded and s.node_finish_ms[dep] > max_ms) {
                max_ms = s.node_finish_ms[dep];
            }
        }
    }
    return max_ms;
}

/// Advances critical-path simulated elapsed time for one attempt of `index`
/// (propagating upstream dependency finish times and any prior retry backoffs)
/// and checks `budget.max_duration_ms` sans-I/O.
pub fn noteSimulatedAttemptMs(s: *Scheduler, arena: Allocator, index: usize, duration_ms: u64) Allocator.Error!void {
    const start_ms = s.retry_ready_ms[index] orelse s.depFinishMs(index);
    const finish_ms = start_ms +| duration_ms;
    s.node_finish_ms[index] = finish_ms;
    s.retry_ready_ms[index] = null;
    try s.noteElapsedMs(arena, finish_ms);
}

/// Schedules the next simulated attempt of `index` after `delay_ms` retry backoff.
pub fn noteSimulatedRetryDelayMs(s: *Scheduler, index: usize, delay_ms: u64) void {
    s.retry_ready_ms[index] = s.node_finish_ms[index] +| delay_ms;
}

fn checkBudget(s: *Scheduler, arena: Allocator) Allocator.Error!void {
    if (s.budget_exceeded != null) return;
    const b = s.wf.budget orelse return;
    if (b.max_input_tokens) |limit| {
        if (s.spent_input_tokens > limit) {
            s.budget_exceeded = try std.fmt.allocPrint(
                arena,
                "max_input_tokens budget exceeded ({d} > {d})",
                .{ s.spent_input_tokens, limit },
            );
        }
    }
    if (s.budget_exceeded == null) {
        if (b.max_output_tokens) |limit| {
            if (s.spent_output_tokens > limit) {
                s.budget_exceeded = try std.fmt.allocPrint(
                    arena,
                    "max_output_tokens budget exceeded ({d} > {d})",
                    .{ s.spent_output_tokens, limit },
                );
            }
        }
    }
    if (s.budget_exceeded == null) {
        if (b.max_total_tokens) |limit| {
            const total = s.spent_input_tokens +| s.spent_output_tokens;
            if (total > limit) {
                s.budget_exceeded = try std.fmt.allocPrint(
                    arena,
                    "max_total_tokens budget exceeded ({d} > {d})",
                    .{ total, limit },
                );
            }
        }
    }
    if (s.budget_exceeded == null) {
        if (b.max_duration_ms) |limit| {
            if (s.elapsed_ms > limit) {
                s.budget_exceeded = try std.fmt.allocPrint(
                    arena,
                    "max_duration_ms budget exceeded ({d}ms > {d}ms)",
                    .{ s.elapsed_ms, limit },
                );
            }
        }
    }
    if (s.budget_exceeded != null) {
        for (s.retry_waiting) |*w| w.* = false;
        s.pending_retries = 0;
    }
}

/// Snapshots all succeeded results so far in topological order.
pub fn checkpoint(s: *const Scheduler, arena: Allocator) Allocator.Error![]const Result {
    var list: std.ArrayList(Result) = .empty;
    for (s.graph.order) |index| {
        if (s.results[index]) |res| {
            if (res.status == .succeeded) try list.append(arena, res);
        }
    }
    return list.items;
}

/// Builds the final topological report once execution finishes.
pub fn finish(s: *const Scheduler, arena: Allocator) Allocator.Error!Report {
    std.debug.assert(s.running == 0);
    const ordered = try arena.alloc(Result, s.wf.nodes.len);
    var report: Report = .{
        .results = ordered,
        .canceled = s.canceled,
        .budget_exceeded = s.budget_exceeded,
        .total_input_tokens = s.spent_input_tokens,
        .total_output_tokens = s.spent_output_tokens,
        .elapsed_ms = s.elapsed_ms,
    };
    for (s.graph.order, ordered) |index, *out| {
        out.* = s.results[index] orelse .{ .node = s.wf.nodes[index].id, .status = .skipped };
        switch (out.status) {
            .succeeded => {
                if (out.cached) report.cached += 1;
                if (out.fallback_used) report.fallbacks_used += 1;
            },
            .failed => report.failed += 1,
            .skipped => {
                report.skipped += 1;
                if (s.skip_kind[index] == .condition) report.condition_skipped += 1;
            },
        }
    }
    report.outputs = try s.resolveWorkflowOutputs(arena);
    return report;
}

fn resolveWorkflowOutputs(s: *const Scheduler, arena: Allocator) Allocator.Error![]const NamedOutput {
    if (s.wf.outputs.len == 0) return &.{};
    var resolved: std.ArrayList(NamedOutput) = try .initCapacity(arena, s.wf.outputs.len);

    for (s.wf.outputs) |spec| {
        var target_idx: ?usize = null;
        for (s.wf.nodes, 0..) |n, idx| {
            if (std.mem.eql(u8, n.id, spec.node)) {
                target_idx = idx;
                break;
            }
        }
        const idx = target_idx orelse continue;
        const res = s.results[idx] orelse Result{ .node = s.wf.nodes[idx].id, .status = .skipped };

        switch (res.status) {
            .succeeded => {
                if (spec.pointer) |ptr| {
                    if (try extractJsonPointer(arena, res.output, ptr)) |val| {
                        if (val != .null) {
                            const formatted = try jsonValueToScalar(arena, val);
                            resolved.appendAssumeCapacity(.{ .name = spec.name, .value = try toUtf8(arena, formatted) });
                            continue;
                        }
                    }
                    if (spec.default) |def| {
                        resolved.appendAssumeCapacity(.{ .name = spec.name, .value = try toUtf8(arena, def) });
                    } else if (!spec.optional) {
                        resolved.appendAssumeCapacity(.{ .name = spec.name, .value = "" });
                    }
                } else {
                    resolved.appendAssumeCapacity(.{ .name = spec.name, .value = res.output });
                }
            },
            .skipped => {
                if (s.skip_kind[idx] == .condition) {
                    if (spec.default) |def| {
                        resolved.appendAssumeCapacity(.{ .name = spec.name, .value = try toUtf8(arena, def) });
                    } else if (!spec.optional) {
                        resolved.appendAssumeCapacity(.{ .name = spec.name, .value = "" });
                    }
                }
            },
            .failed => {},
        }
    }
    return resolved.items;
}

/// Formats resolved workflow `outputs` as an indented JSON object `{ "<name>": "<value>", ... }`.
pub fn formatOutputsJson(arena: Allocator, outputs: []const NamedOutput) Allocator.Error![]const u8 {
    var map: std.json.ObjectMap = .empty;
    for (outputs) |entry| {
        try map.put(arena, entry.name, .{ .string = entry.value });
    }
    return std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = map }, .{ .whitespace = .indent_2 });
}

fn notifyDependents(s: *Scheduler, arena: Allocator, index: usize) Allocator.Error!void {
    for (s.graph.dependents[index]) |dep_idx| {
        if (s.results[dep_idx] != null) continue;
        std.debug.assert(s.waiting[dep_idx] > 0);
        s.waiting[dep_idx] -= 1;
        if (s.waiting[dep_idx] == 0) {
            try s.settleNode(arena, dep_idx);
        }
    }
}

fn settleNode(s: *Scheduler, arena: Allocator, index: usize) Allocator.Error!void {
    if (s.results[index] != null) return;
    const node = s.wf.nodes[index];
    const deps = s.graph.dependencies[index];

    var any_bad = false;
    var succeeded_count: usize = 0;
    var cond_skipped_count: usize = 0;
    for (deps) |dep| {
        const res = s.results[dep].?;
        switch (res.status) {
            .succeeded => succeeded_count += 1,
            .failed => any_bad = true,
            .skipped => {
                if (s.skip_kind[dep] == .condition) {
                    cond_skipped_count += 1;
                } else {
                    any_bad = true;
                }
            },
        }
    }

    if (any_bad) {
        try s.markSkipped(arena, index, .dependency, "upstream dependency failed");
        return;
    }
    if (deps.len > 0) {
        switch (node.join) {
            .all => if (cond_skipped_count > 0) {
                try s.markSkipped(arena, index, .condition, "upstream branch skipped");
                return;
            },
            .any => if (succeeded_count == 0) {
                try s.markSkipped(arena, index, .condition, "all upstream branches skipped");
                return;
            },
        }
    }

    if (node.when) |pred| {
        const matched = try s.evalWhenPredicate(arena, index, pred);
        if (!matched) {
            try s.markSkipped(arena, index, .condition, "when condition false");
            return;
        }
    }

    try s.ready.append(arena, index);
}

fn markSkipped(
    s: *Scheduler,
    arena: Allocator,
    index: usize,
    kind: SkipKind,
    reason: []const u8,
) Allocator.Error!void {
    const node_id = s.wf.nodes[index].id;
    s.results[index] = .{ .node = node_id, .status = .skipped };
    s.skip_kind[index] = kind;
    if (kind == .condition) {
        try s.skipped_events.append(arena, .{
            .index = index,
            .node = node_id,
            .reason = reason,
        });
    }
    try s.notifyDependents(arena, index);
}

fn evalWhenPredicate(
    s: *const Scheduler,
    arena: Allocator,
    node_index: usize,
    pred: workflow.WhenPredicate,
) Allocator.Error!bool {
    var target_present = false;
    var raw_text: []const u8 = "";

    switch (pred.source) {
        .node => |ref_node| {
            for (s.graph.dependencies[node_index]) |dep| {
                if (std.mem.eql(u8, s.wf.nodes[dep].id, ref_node)) {
                    if (s.results[dep]) |res| {
                        if (res.status == .succeeded) {
                            target_present = true;
                            raw_text = res.output;
                        }
                    }
                    break;
                }
            }
        },
        .input => |ref_input| {
            for (s.workflow_inputs) |wi| {
                if (std.mem.eql(u8, wi.node, ref_input)) {
                    target_present = true;
                    raw_text = wi.output;
                    break;
                }
            }
        },
    }

    return evalPredicateValue(arena, target_present, raw_text, pred.pointer, pred.op);
}

/// Evaluates a `WhenOp` (with optional RFC 6901 `pointer`) against a scalar or
/// JSON string value without side effects. Shared by `Scheduler`, `plan_export`,
/// and `eval_runner`.
pub fn evalPredicateValue(
    arena: Allocator,
    target_present: bool,
    raw_text: []const u8,
    pointer: ?[]const u8,
    op: workflow.WhenOp,
) Allocator.Error!bool {
    if (pointer) |ptr| {
        const maybe_val: ?std.json.Value = if (!target_present)
            null
        else
            try extractJsonPointer(arena, raw_text, ptr);

        return switch (op) {
            .exists => |want| (if (maybe_val) |v| v != .null else false) == want,
            .is_empty => |want| isJsonValueEmpty(maybe_val) == want,
            .equals => |want| if (maybe_val) |v| (if (v == .null) false else std.mem.eql(u8, try jsonValueToScalar(arena, v), want)) else false,
            .not_equals => |want| if (maybe_val) |v| (if (v == .null) true else !std.mem.eql(u8, try jsonValueToScalar(arena, v), want)) else true,
            .contains => |needle| if (maybe_val) |v| try jsonValueContainsScalar(arena, v, needle) else false,
            .starts_with => |prefix| if (maybe_val) |v| (if (v == .null) false else std.mem.startsWith(u8, try jsonValueToScalar(arena, v), prefix)) else false,
            .ends_with => |suffix| if (maybe_val) |v| (if (v == .null) false else std.mem.endsWith(u8, try jsonValueToScalar(arena, v), suffix)) else false,
            .in => |candidates| if (maybe_val) |v| blk: {
                if (v == .null) break :blk false;
                const actual = try jsonValueToScalar(arena, v);
                break :blk sliceContainsStr(candidates, actual);
            } else false,
            .gt => |bound| if (maybe_val) |v| (if (jsonValueToFiniteNumber(v)) |num| num > bound else false) else false,
            .gte => |bound| if (maybe_val) |v| (if (jsonValueToFiniteNumber(v)) |num| num >= bound else false) else false,
            .lt => |bound| if (maybe_val) |v| (if (jsonValueToFiniteNumber(v)) |num| num < bound else false) else false,
            .lte => |bound| if (maybe_val) |v| (if (jsonValueToFiniteNumber(v)) |num| num <= bound else false) else false,
        };
    }

    return switch (op) {
        .exists => |want| (target_present and raw_text.len > 0) == want,
        .is_empty => |want| isRawValueEmpty(arena, target_present, raw_text) == want,
        .equals => |want| target_present and std.mem.eql(u8, raw_text, want),
        .not_equals => |want| !target_present or !std.mem.eql(u8, raw_text, want),
        .contains => |needle| if (!target_present) false else blk: {
            if (std.json.parseFromSliceLeaky(std.json.Value, arena, raw_text, .{})) |parsed| {
                if (parsed == .array or parsed == .string) break :blk try jsonValueContainsScalar(arena, parsed, needle);
            } else |_| {}
            break :blk std.mem.indexOf(u8, raw_text, needle) != null;
        },
        .starts_with => |prefix| target_present and std.mem.startsWith(u8, raw_text, prefix),
        .ends_with => |suffix| target_present and std.mem.endsWith(u8, raw_text, suffix),
        .in => |candidates| target_present and sliceContainsStr(candidates, raw_text),
        .gt => |bound| if (target_present) (if (parseFiniteText(raw_text)) |num| num > bound else false) else false,
        .gte => |bound| if (target_present) (if (parseFiniteText(raw_text)) |num| num >= bound else false) else false,
        .lt => |bound| if (target_present) (if (parseFiniteText(raw_text)) |num| num < bound else false) else false,
        .lte => |bound| if (target_present) (if (parseFiniteText(raw_text)) |num| num <= bound else false) else false,
    };
}

fn isJsonValueEmpty(maybe_val: ?std.json.Value) bool {
    const v = maybe_val orelse return true;
    return switch (v) {
        .null => true,
        .string => |s| s.len == 0,
        .array => |arr| arr.items.len == 0,
        .object => |obj| obj.count() == 0,
        .bool, .integer, .float, .number_string => false,
    };
}

fn isRawValueEmpty(arena: Allocator, target_present: bool, raw_text: []const u8) bool {
    if (!target_present or raw_text.len == 0) return true;
    if (std.json.parseFromSliceLeaky(std.json.Value, arena, raw_text, .{})) |parsed| {
        return isJsonValueEmpty(parsed);
    } else |_| {
        return false;
    }
}

fn parseFiniteText(raw_text: []const u8) ?f64 {
    const trimmed = std.mem.trim(u8, raw_text, &std.ascii.whitespace);
    if (trimmed.len == 0) return null;
    const val = std.fmt.parseFloat(f64, trimmed) catch return null;
    return if (std.math.isFinite(val)) val else null;
}

fn jsonValueToFiniteNumber(v: std.json.Value) ?f64 {
    return switch (v) {
        .integer => |n| @floatFromInt(n),
        .float => |n| if (std.math.isFinite(n)) n else null,
        .number_string, .string => |s| parseFiniteText(s),
        else => null,
    };
}

/// Evaluates an RFC 6901 JSON Pointer (`""` or `"/a/0/b~1c"`) against JSON text.
pub fn extractJsonPointer(
    arena: Allocator,
    json_bytes: []const u8,
    pointer: []const u8,
) Allocator.Error!?std.json.Value {
    const root = std.json.parseFromSliceLeaky(std.json.Value, arena, json_bytes, .{}) catch return null;
    if (pointer.len == 0) return root;
    if (pointer[0] != '/') return null;

    var cur = root;
    var rest = pointer[1..];
    while (true) {
        const slash = std.mem.indexOfScalar(u8, rest, '/');
        const raw_tok = if (slash) |idx| rest[0..idx] else rest;
        const tok = try unescapeJsonPointerToken(arena, raw_tok);

        switch (cur) {
            .object => |m| cur = m.get(tok) orelse return null,
            .array => |arr| {
                const arr_idx = parseJsonPointerIndex(tok) orelse return null;
                if (arr_idx >= arr.items.len) return null;
                cur = arr.items[arr_idx];
            },
            else => return null,
        }

        if (slash) |idx| {
            rest = rest[idx + 1 ..];
        } else {
            break;
        }
    }
    return cur;
}

fn unescapeJsonPointerToken(arena: Allocator, tok: []const u8) Allocator.Error![]const u8 {
    if (std.mem.indexOfScalar(u8, tok, '~') == null) return tok;
    var out: std.ArrayList(u8) = try .initCapacity(arena, tok.len);
    var i: usize = 0;
    while (i < tok.len) : (i += 1) {
        if (tok[i] == '~' and i + 1 < tok.len) {
            if (tok[i + 1] == '0') {
                out.appendAssumeCapacity('~');
                i += 1;
                continue;
            }
            if (tok[i + 1] == '1') {
                out.appendAssumeCapacity('/');
                i += 1;
                continue;
            }
        }
        out.appendAssumeCapacity(tok[i]);
    }
    return out.items;
}

fn parseJsonPointerIndex(tok: []const u8) ?usize {
    if (tok.len == 0) return null;
    if (tok.len > 1 and tok[0] == '0') return null; // RFC 6901 forbids leading zeros.
    for (tok) |ch| {
        if (!std.ascii.isDigit(ch)) return null;
    }
    return std.fmt.parseInt(usize, tok, 10) catch null;
}

fn jsonValueToScalar(arena: Allocator, v: std.json.Value) Allocator.Error![]const u8 {
    return switch (v) {
        .string => |s| s,
        .integer => |n| std.fmt.allocPrint(arena, "{d}", .{n}),
        .float => |n| std.fmt.allocPrint(arena, "{d}", .{n}),
        .number_string => |s| s,
        .bool => |b| if (b) "true" else "false",
        .null => "",
        .array, .object => std.json.Stringify.valueAlloc(arena, v, .{}),
    };
}

fn jsonValueContainsScalar(arena: Allocator, container: std.json.Value, needle: []const u8) Allocator.Error!bool {
    return switch (container) {
        .string => |s| std.mem.indexOf(u8, s, needle) != null,
        .array => |arr| blk: {
            for (arr.items) |el| {
                if (el == .null) continue;
                const s = try jsonValueToScalar(arena, el);
                if (std.mem.eql(u8, s, needle)) break :blk true;
            }
            break :blk false;
        },
        else => false,
    };
}

fn sliceContainsStr(candidates: []const []const u8, actual: []const u8) bool {
    for (candidates) |c| {
        if (std.mem.eql(u8, c, actual)) return true;
    }
    return false;
}

/// Encodes checkpoint results as indented JSON.
pub fn formatCheckpoint(arena: Allocator, results: []const Result) Allocator.Error![]const u8 {
    return std.json.Stringify.valueAlloc(arena, results, .{ .whitespace = .indent_2 });
}

/// Decodes checkpoint JSON produced by `formatCheckpoint` or `dagobert run`.
pub fn parseCheckpoint(
    arena: Allocator,
    json_bytes: []const u8,
    diag: *[]const u8,
) error{ InvalidCheckpoint, OutOfMemory }![]const Result {
    const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, json_bytes, .{}) catch {
        diag.* = "checkpoint is not valid JSON";
        return error.InvalidCheckpoint;
    };
    if (parsed != .array) {
        diag.* = "checkpoint root must be a JSON array";
        return error.InvalidCheckpoint;
    }
    const out = try arena.alloc(Result, parsed.array.items.len);
    for (parsed.array.items, out) |item, *res| {
        if (item != .object) {
            diag.* = "checkpoint entry must be a JSON object";
            return error.InvalidCheckpoint;
        }
        res.* = try parseResultObject(arena, item.object, diag);
    }
    return out;
}

fn parseResultObject(
    arena: Allocator,
    obj: std.json.ObjectMap,
    diag: *[]const u8,
) error{ InvalidCheckpoint, OutOfMemory }!Result {
    for (obj.keys()) |key| {
        const known = std.mem.eql(u8, key, "node") or
            std.mem.eql(u8, key, "status") or
            std.mem.eql(u8, key, "output") or
            std.mem.eql(u8, key, "error") or
            std.mem.eql(u8, key, "usage") or
            std.mem.eql(u8, key, "attempts") or
            std.mem.eql(u8, key, "cached") or
            std.mem.eql(u8, key, "fallback_used");
        if (!known) {
            diag.* = try std.fmt.allocPrint(arena, "checkpoint entry has unknown field \"{s}\"", .{key});
            return error.InvalidCheckpoint;
        }
    }
    const node_val = obj.get("node") orelse {
        diag.* = "checkpoint entry missing \"node\"";
        return error.InvalidCheckpoint;
    };
    if (node_val != .string or node_val.string.len == 0) {
        diag.* = "checkpoint \"node\" must be a non-empty string";
        return error.InvalidCheckpoint;
    }
    const status_val = obj.get("status") orelse {
        diag.* = "checkpoint entry missing \"status\"";
        return error.InvalidCheckpoint;
    };
    if (status_val != .string) {
        diag.* = "checkpoint \"status\" must be a string";
        return error.InvalidCheckpoint;
    }
    const status = std.meta.stringToEnum(Status, status_val.string) orelse {
        diag.* = try std.fmt.allocPrint(arena, "checkpoint has invalid status \"{s}\"", .{status_val.string});
        return error.InvalidCheckpoint;
    };

    var res: Result = .{ .node = node_val.string, .status = status };
    if (obj.get("output")) |v| {
        if (v != .string) {
            diag.* = "checkpoint \"output\" must be a string";
            return error.InvalidCheckpoint;
        }
        res.output = v.string;
    }
    if (obj.get("error")) |v| {
        if (v != .string) {
            diag.* = "checkpoint \"error\" must be a string";
            return error.InvalidCheckpoint;
        }
        res.@"error" = v.string;
    }
    if (obj.get("usage")) |v| {
        if (v != .object) {
            diag.* = "checkpoint \"usage\" must be an object";
            return error.InvalidCheckpoint;
        }
        res.usage = try parseUsageObject(arena, v.object, diag);
    }
    if (obj.get("attempts")) |v| {
        if (v != .integer or v.integer <= 0 or v.integer > std.math.maxInt(u32)) {
            diag.* = "checkpoint \"attempts\" must be a positive integer";
            return error.InvalidCheckpoint;
        }
        res.attempts = @intCast(v.integer);
    }
    if (obj.get("cached")) |v| {
        if (v != .bool) {
            diag.* = "checkpoint \"cached\" must be a boolean";
            return error.InvalidCheckpoint;
        }
        res.cached = v.bool;
    }
    if (obj.get("fallback_used")) |v| {
        if (v != .bool) {
            diag.* = "checkpoint \"fallback_used\" must be a boolean";
            return error.InvalidCheckpoint;
        }
        res.fallback_used = v.bool;
    }
    return res;
}

fn parseUsageObject(
    arena: Allocator,
    obj: std.json.ObjectMap,
    diag: *[]const u8,
) error{ InvalidCheckpoint, OutOfMemory }!Executor.Usage {
    var usage: Executor.Usage = .{};
    for (obj.keys()) |key| {
        if (std.mem.eql(u8, key, "model")) {
            const v = obj.get(key).?;
            if (v != .string) {
                diag.* = "checkpoint usage \"model\" must be a string";
                return error.InvalidCheckpoint;
            }
            usage.model = v.string;
        } else if (std.mem.eql(u8, key, "input_tokens")) {
            const v = obj.get(key).?;
            if (v != .integer or v.integer < 0) {
                diag.* = "checkpoint usage \"input_tokens\" must be a non-negative integer";
                return error.InvalidCheckpoint;
            }
            usage.input_tokens = @intCast(v.integer);
        } else if (std.mem.eql(u8, key, "output_tokens")) {
            const v = obj.get(key).?;
            if (v != .integer or v.integer < 0) {
                diag.* = "checkpoint usage \"output_tokens\" must be a non-negative integer";
                return error.InvalidCheckpoint;
            }
            usage.output_tokens = @intCast(v.integer);
        } else {
            diag.* = try std.fmt.allocPrint(arena, "checkpoint usage has unknown field \"{s}\"", .{key});
            return error.InvalidCheckpoint;
        }
    }
    return usage;
}

fn inputLessThan(_: void, a: Executor.Input, b: Executor.Input) bool {
    return std.mem.lessThan(u8, a.node, b.node);
}

/// Outputs end up in JSON, which cannot carry arbitrary bytes.
pub fn toUtf8(arena: Allocator, bytes: []const u8) Allocator.Error![]const u8 {
    if (std.unicode.utf8ValidateSlice(bytes)) return bytes;
    return std.fmt.allocPrint(arena, "{f}", .{std.unicode.fmtUtf8(bytes)});
}

const testing = std.testing;

fn makeGraph(arena: Allocator, wf: workflow.Workflow) !dag.Graph {
    const vertices = try arena.alloc(dag.Node, wf.nodes.len);
    for (wf.nodes, vertices) |n, *v| v.* = .{ .id = n.id, .depends_on = n.depends_on };
    var diag: []const u8 = "";
    return dag.Graph.init(arena, vertices, &diag);
}

test "steps diamond graph respecting concurrency and sorted inputs" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf: workflow.Workflow = .{
        .name = "diamond",
        .nodes = &.{
            .{ .id = "root", .type = "t" },
            .{ .id = "z_branch", .type = "t", .depends_on = &.{"root"} },
            .{ .id = "a_branch", .type = "t", .depends_on = &.{"root"} },
            .{ .id = "join", .type = "t", .depends_on = &.{ "z_branch", "a_branch" } },
        },
    };
    var sched = try Scheduler.init(a, wf, try makeGraph(a, wf), 1);
    try testing.expect(!sched.isDone());

    const j0 = (try sched.next(a)).?;
    try testing.expectEqualStrings("root", j0.node.id);
    // Concurrency is 1, so no second job yet.
    try testing.expectEqual(null, try sched.next(a));
    _ = try sched.complete(a, j0.index, .{ .output = "r" });

    const j1 = (try sched.next(a)).?;
    try testing.expectEqual(null, try sched.next(a));
    _ = try sched.complete(a, j1.index, .{ .output = "out1" });

    const j2 = (try sched.next(a)).?;
    _ = try sched.complete(a, j2.index, .{ .output = "out2" });

    const j3 = (try sched.next(a)).?;
    try testing.expectEqualStrings("join", j3.node.id);
    try testing.expectEqual(2, j3.inputs.len);
    try testing.expectEqualStrings("a_branch", j3.inputs[0].node);
    try testing.expectEqualStrings("z_branch", j3.inputs[1].node);
    _ = try sched.complete(a, j3.index, .{
        .output = "joined",
        .usage = .{ .model = "gpt-4o", .input_tokens = 10, .output_tokens = 5 },
    });

    try testing.expect(sched.isDone());
    const report = try sched.finish(a);
    try testing.expect(report.succeeded());
    try testing.expectEqual(10, report.total_input_tokens);
    try testing.expectEqual(5, report.total_output_tokens);
}

test "checkpoints succeeded nodes and resumes remaining frontier" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf: workflow.Workflow = .{
        .name = "resume",
        .nodes = &.{
            .{ .id = "fetch", .type = "t" },
            .{ .id = "transform", .type = "t", .depends_on = &.{"fetch"} },
            .{ .id = "publish", .type = "t", .depends_on = &.{"transform"} },
        },
    };
    const graph = try makeGraph(a, wf);

    var first = try Scheduler.init(a, wf, graph, 2);
    const j0 = (try first.next(a)).?;
    _ = try first.complete(a, j0.index, .{
        .output = "raw-payload",
        .usage = .{ .model = "embed-1", .input_tokens = 7, .output_tokens = 0 },
    });
    const j1 = (try first.next(a)).?;
    _ = try first.complete(a, j1.index, .{ .failure = "transient timeout" });

    const saved_json = try formatCheckpoint(a, try first.checkpoint(a));
    var diag: []const u8 = "";
    const restored = try parseCheckpoint(a, saved_json, &diag);
    try testing.expectEqual(1, restored.len);
    try testing.expectEqualStrings("fetch", restored[0].node);

    var resumed = try Scheduler.init(a, wf, graph, 2);
    try resumed.resumeFrom(a, restored, &diag);
    // "fetch" is skipped because it already succeeded; "transform" is immediately ready with fetch's output!
    const next_job = (try resumed.next(a)).?;
    try testing.expectEqualStrings("transform", next_job.node.id);
    try testing.expectEqualStrings("raw-payload", next_job.inputs[0].output);
    _ = try resumed.complete(a, next_job.index, .{ .output = "clean-payload" });

    const last_job = (try resumed.next(a)).?;
    try testing.expectEqualStrings("publish", last_job.node.id);
    try testing.expectEqualStrings("clean-payload", last_job.inputs[0].output);
    _ = try resumed.complete(a, last_job.index, .{ .output = "ok" });

    const report = try resumed.finish(a);
    try testing.expect(report.succeeded());
    try testing.expectEqual(7, report.total_input_tokens);
}

test "rejects invalid checkpoints" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf: workflow.Workflow = .{
        .name = "x",
        .nodes = &.{
            .{ .id = "parent", .type = "t" },
            .{ .id = "child", .type = "t", .depends_on = &.{"parent"} },
        },
    };
    const graph = try makeGraph(a, wf);
    var diag: []const u8 = "";

    // Causally invalid: child succeeded while parent is absent.
    var s1 = try Scheduler.init(a, wf, graph, 1);
    try testing.expectError(error.InvalidCheckpoint, s1.resumeFrom(a, &.{
        .{ .node = "child", .status = .succeeded, .output = "x" },
    }, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "dependency \"parent\"") != null);

    // Unknown node in checkpoint.
    var s2 = try Scheduler.init(a, wf, graph, 1);
    try testing.expectError(error.InvalidCheckpoint, s2.resumeFrom(a, &.{
        .{ .node = "ghost", .status = .succeeded },
    }, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "unknown node \"ghost\"") != null);

    // Unknown field in JSON.
    try testing.expectError(
        error.InvalidCheckpoint,
        parseCheckpoint(a, "[{\"node\":\"parent\",\"status\":\"succeeded\",\"extra\":1}]", &diag),
    );
}

test "schedules exponential backoff retries, accumulates token usage across attempts, and skips downstream only on exhaustion" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf: workflow.Workflow = .{
        .name = "retries",
        .nodes = &.{
            .{
                .id = "flaky",
                .type = "llm",
                .retry = .{ .max_attempts = 3, .backoff_ms = 50, .max_backoff_ms = 80 },
            },
            .{ .id = "downstream", .type = "t", .depends_on = &.{"flaky"} },
        },
    };
    const graph = try makeGraph(a, wf);
    var sched = try Scheduler.init(a, wf, graph, 2);

    // Attempt 1 fails -> backoff 50ms.
    const j1 = (try sched.next(a)).?;
    try testing.expectEqual(1, j1.attempt);
    const c1 = try sched.completeOutcome(a, j1.index, .{
        .failure = "rate limited",
        .usage = .{ .model = "gpt-4o", .input_tokens = 10, .output_tokens = 2 },
    });
    try testing.expectEqual(2, c1.retry.attempt);
    try testing.expectEqual(50, c1.retry.delay_ms);
    try testing.expect(!sched.isDone());
    try testing.expectEqual(null, try sched.next(a));

    // Attempt 2 fails -> backoff min(100, 80) = 80ms.
    try testing.expect(try sched.releaseRetry(a, c1.retry.index));
    const j2 = (try sched.next(a)).?;
    try testing.expectEqual(2, j2.attempt);
    const c2 = try sched.completeOutcome(a, j2.index, .{
        .failure = "bad gateway",
        .usage = .{ .model = "gpt-4o", .input_tokens = 10, .output_tokens = 1 },
    });
    try testing.expectEqual(3, c2.retry.attempt);
    try testing.expectEqual(80, c2.retry.delay_ms);

    // Attempt 3 succeeds -> unlocks downstream with accumulated 30 input / 8 output tokens!
    try testing.expect(try sched.releaseRetry(a, c2.retry.index));
    const j3 = (try sched.next(a)).?;
    try testing.expectEqual(3, j3.attempt);
    const c3 = try sched.completeOutcome(a, j3.index, .{
        .output = "recovered",
        .usage = .{ .model = "gpt-4o", .input_tokens = 10, .output_tokens = 5 },
    });
    try testing.expectEqual(.succeeded, c3.finished.status);
    try testing.expectEqual(3, c3.finished.attempts);

    const j_down = (try sched.next(a)).?;
    try testing.expectEqualStrings("downstream", j_down.node.id);
    try testing.expectEqualStrings("recovered", j_down.inputs[0].output);
    _ = try sched.completeOutcome(a, j_down.index, .{ .output = "done" });

    const report = try sched.finish(a);
    try testing.expect(report.succeeded());
    try testing.expectEqual(30, report.total_input_tokens);
    try testing.expectEqual(8, report.total_output_tokens);
}

test "evaluates when predicates, RFC 6901 JSON pointers, join:any, failure propagation, and checkpoints" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // RFC 6901 pointer extraction including ~0 and ~1 escapes and array indexing.
    const sample_json =
        \\{"route":"fast","tags":["zig","wasm"],"a/b~c":[{"score":9}]}
    ;
    try testing.expectEqualStrings("fast", (try extractJsonPointer(a, sample_json, "/route")).?.string);
    try testing.expectEqualStrings("wasm", (try extractJsonPointer(a, sample_json, "/tags/1")).?.string);
    try testing.expectEqual(9, (try extractJsonPointer(a, sample_json, "/a~1b~0c/0/score")).?.integer);
    try testing.expectEqual(null, try extractJsonPointer(a, sample_json, "/tags/01"));
    try testing.expectEqual(null, try extractJsonPointer(a, sample_json, "/missing"));

    var diag: []const u8 = "";
    const wf = try workflow.parse(a,
        \\name: conditional-router
        \\inputs:
        \\  mode:
        \\    type: string
        \\nodes:
        \\  - id: classify
        \\    type: t
        \\  - id: fast_branch
        \\    type: t
        \\    depends_on: [classify]
        \\    when:
        \\      node: classify
        \\      pointer: /route
        \\      equals: fast
        \\  - id: deep_branch
        \\    type: t
        \\    depends_on: [classify]
        \\    when:
        \\      node: classify
        \\      pointer: /route
        \\      in: [deep, thorough]
        \\  - id: deep_post
        \\    type: t
        \\    depends_on: [deep_branch]
        \\  - id: merge
        \\    type: t
        \\    depends_on: [fast_branch, deep_post]
        \\    join: any
        \\  - id: audit
        \\    type: t
        \\    depends_on: [merge]
        \\    when:
        \\      input: mode
        \\      not_equals: silent
    , &diag);
    const graph = try makeGraph(a, wf);
    const wf_inputs: []const Executor.Input = &.{.{ .node = "mode", .output = "silent" }};

    var sched = try Scheduler.initWithInputs(a, wf, graph, 4, wf_inputs);
    const j_cls = (try sched.next(a)).?;
    try testing.expectEqualStrings("classify", j_cls.node.id);
    try testing.expectEqual(1, j_cls.workflow_inputs.len);
    _ = try sched.complete(a, j_cls.index, .{ .output = "{\"route\":\"fast\"}" });

    // deep_branch and deep_post cascade-skip immediately without ever yielding jobs!
    const sk1 = sched.takeSkipped().?;
    try testing.expectEqualStrings("deep_branch", sk1.node);
    const sk2 = sched.takeSkipped().?;
    try testing.expectEqualStrings("deep_post", sk2.node);
    try testing.expectEqual(null, sched.takeSkipped());

    const j_fast = (try sched.next(a)).?;
    try testing.expectEqualStrings("fast_branch", j_fast.node.id);
    try testing.expectEqual(null, try sched.next(a));
    _ = try sched.complete(a, j_fast.index, .{ .output = "fast-result" });

    // merge (join: any) runs with ONLY the succeeded dependency ("fast_branch") in inputs.
    const j_merge = (try sched.next(a)).?;
    try testing.expectEqualStrings("merge", j_merge.node.id);
    try testing.expectEqual(1, j_merge.inputs.len);
    try testing.expectEqualStrings("fast_branch", j_merge.inputs[0].node);
    try testing.expectEqualStrings("fast-result", j_merge.inputs[0].output);
    _ = try sched.complete(a, j_merge.index, .{ .output = "merged-ok" });

    // audit's input predicate (mode != "silent") is false -> condition-skipped!
    const sk3 = sched.takeSkipped().?;
    try testing.expectEqualStrings("audit", sk3.node);
    try testing.expect(sched.isDone());

    const report = try sched.finish(a);
    try testing.expect(report.succeeded());
    try testing.expectEqual(0, report.failed);
    try testing.expectEqual(3, report.skipped);
    try testing.expectEqual(3, report.condition_skipped);

    // Checkpoint & resume compatibility across join:any where deep_post was condition-skipped!
    const saved = try formatCheckpoint(a, try sched.checkpoint(a));
    const prior = try parseCheckpoint(a, saved, &diag);
    var resumed = try Scheduler.initWithInputs(
        a,
        wf,
        graph,
        4,
        &.{.{ .node = "mode", .output = "verbose" }},
    );
    try resumed.resumeFrom(a, prior, &diag);
    // classify, fast_branch, and merge already succeeded; audit now runs because mode="verbose"!
    const j_audit = (try resumed.next(a)).?;
    try testing.expectEqualStrings("audit", j_audit.node.id);
    _ = try resumed.complete(a, j_audit.index, .{ .output = "audited" });
    const resumed_rep = try resumed.finish(a);
    try testing.expect(resumed_rep.succeeded());
    try testing.expectEqual(2, resumed_rep.condition_skipped);

    // Failure propagation: if taken fast_branch FAILS, join:any merge MUST NOT mask the failure!
    var fail_sched = try Scheduler.initWithInputs(a, wf, graph, 4, wf_inputs);
    const fc = (try fail_sched.next(a)).?;
    _ = try fail_sched.complete(a, fc.index, .{ .output = "{\"route\":\"fast\"}" });
    const ff = (try fail_sched.next(a)).?;
    _ = try fail_sched.complete(a, ff.index, .{ .failure = "boom" });
    try testing.expectEqual(null, try fail_sched.next(a));
    try testing.expect(fail_sched.isDone());
    const fail_rep = try fail_sched.finish(a);
    try testing.expect(!fail_rep.succeeded());
    try testing.expectEqual(1, fail_rep.failed);
    // deep_branch & deep_post were condition-skipped (2), while merge & audit were dependency-skipped!
    try testing.expectEqual(4, fail_rep.skipped);
    try testing.expectEqual(2, fail_rep.condition_skipped);
}

test "resolves declared workflow outputs, RFC 6901 pointers, defaults, optional entries, and cached completions" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: []const u8 = "";

    const wf = try workflow.parse(a,
        \\name: outputs-demo
        \\inputs:
        \\  flag: { type: boolean, default: false }
        \\outputs:
        \\  headline:
        \\    node: build_json
        \\    pointer: /summary/title
        \\  full_json: build_json
        \\  skipped_with_default:
        \\    node: optional_branch
        \\    default: branch-not-taken
        \\  skipped_optional:
        \\    node: optional_branch
        \\    optional: true
        \\  missing_ptr_optional:
        \\    node: build_json
        \\    pointer: /summary/absent
        \\    optional: true
        \\nodes:
        \\  - id: build_json
        \\    type: template
        \\    cache: true
        \\  - id: optional_branch
        \\    type: template
        \\    depends_on: [build_json]
        \\    when:
        \\      input: flag
        \\      equals: true
    , &diag);

    const vertices = try a.alloc(dag.Node, wf.nodes.len);
    for (wf.nodes, vertices) |n, *v| v.* = .{ .id = n.id, .depends_on = n.depends_on };
    const graph = try dag.Graph.init(a, vertices, &diag);

    var sched = try Scheduler.initWithInputs(
        a,
        wf,
        graph,
        4,
        &.{.{ .node = "flag", .output = "false" }},
    );
    const job = (try sched.next(a)).?;
    try testing.expectEqualStrings("build_json", job.node.id);
    const cached_res = try sched.completeCached(
        a,
        job.index,
        "{\"summary\":{\"title\":\"Cached Result\",\"count\":3}}",
        "gpt-4o-mini",
    );
    try testing.expect(cached_res.cached);
    try testing.expectEqual(0, cached_res.attempts);
    try testing.expect(sched.isDone());

    const report = try sched.finish(a);
    try testing.expect(report.succeeded());
    try testing.expectEqual(1, report.cached);
    try testing.expectEqual(0, report.total_input_tokens);
    try testing.expectEqual(3, report.outputs.len);
    try testing.expectEqualStrings("headline", report.outputs[0].name);
    try testing.expectEqualStrings("Cached Result", report.outputs[0].value);
    try testing.expectEqualStrings("full_json", report.outputs[1].name);
    try testing.expectEqualStrings("{\"summary\":{\"title\":\"Cached Result\",\"count\":3}}", report.outputs[1].value);
    try testing.expectEqualStrings("skipped_with_default", report.outputs[2].name);
    try testing.expectEqualStrings("branch-not-taken", report.outputs[2].value);

    const outputs_json = try formatOutputsJson(a, report.outputs);
    const parsed_outputs = try std.json.parseFromSliceLeaky(std.json.Value, a, outputs_json, .{});
    try testing.expectEqualStrings("Cached Result", parsed_outputs.object.get("headline").?.string);
    try testing.expectEqualStrings("branch-not-taken", parsed_outputs.object.get("skipped_with_default").?.string);
    try testing.expectEqual(null, parsed_outputs.object.get("skipped_optional"));
    try testing.expectEqual(null, parsed_outputs.object.get("missing_ptr_optional"));

    // Checkpoint round-trip preserves cached flag cleanly.
    const cp_bytes = try formatCheckpoint(a, try sched.checkpoint(a));
    const parsed_cp = try parseCheckpoint(a, cp_bytes, &diag);
    try testing.expectEqual(1, parsed_cp.len);
    try testing.expect(parsed_cp[0].cached);
}

test "evaluates numeric when predicates gt gte lt lte over inputs and JSON pointers" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: []const u8 = "";

    const wf = try workflow.parse(a,
        \\name: numeric-when
        \\inputs:
        \\  threshold: { type: number, default: 0.7 }
        \\nodes:
        \\  - id: scorer
        \\    type: template
        \\  - id: high_conf
        \\    type: template
        \\    depends_on: [scorer]
        \\    when:
        \\      node: scorer
        \\      pointer: /0/score
        \\      gte: 0.75
        \\  - id: low_conf
        \\    type: template
        \\    depends_on: [scorer]
        \\    when:
        \\      node: scorer
        \\      pointer: /0/score
        \\      lt: 0.75
        \\  - id: non_numeric_safe
        \\    type: template
        \\    depends_on: [scorer]
        \\    when:
        \\      node: scorer
        \\      pointer: /0/label
        \\      gt: 0
        \\  - id: input_gate
        \\    type: template
        \\    when:
        \\      input: threshold
        \\      lte: 0.7
    , &diag);

    const vertices = try a.alloc(dag.Node, wf.nodes.len);
    for (wf.nodes, vertices) |n, *v| v.* = .{ .id = n.id, .depends_on = n.depends_on };
    const graph = try dag.Graph.init(a, vertices, &diag);

    var sched = try Scheduler.initWithInputs(
        a,
        wf,
        graph,
        4,
        &.{.{ .node = "threshold", .output = "0.7" }},
    );
    while (try sched.next(a)) |job| {
        if (std.mem.eql(u8, job.node.id, "scorer")) {
            _ = try sched.complete(a, job.index, .{
                .output = "[{\"score\":0.82,\"label\":\"doc-a\"}]",
            });
        } else {
            _ = try sched.complete(a, job.index, .{ .output = "ok" });
        }
    }
    const report = try sched.finish(a);
    try testing.expect(report.succeeded());
    try testing.expectEqual(@as(usize, 2), report.condition_skipped);
    for (report.results) |res| {
        if (std.mem.eql(u8, res.node, "high_conf") or std.mem.eql(u8, res.node, "input_gate")) {
            try testing.expectEqual(Status.succeeded, res.status);
        } else if (std.mem.eql(u8, res.node, "low_conf") or std.mem.eql(u8, res.node, "non_numeric_safe")) {
            try testing.expectEqual(Status.skipped, res.status);
        }
    }
}

test "enforces workflow token budget sans-I/O, exempts cache hits, and trips upfront on over-budget checkpoint resume" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf: workflow.Workflow = .{
        .name = "budget-dag",
        .budget = .{ .max_total_tokens = 100 },
        .nodes = &.{
            .{ .id = "cached_step", .type = "llm", .cache = true },
            .{ .id = "heavy_step", .type = "llm", .depends_on = &.{"cached_step"} },
            .{ .id = "downstream", .type = "template", .depends_on = &.{"heavy_step"} },
        },
    };
    const graph = try makeGraph(a, wf);

    // 1. Cache hit spends 0 tokens; heavy_step spends 80 + 30 = 110 > 100 -> halts downstream!
    var sched = try Scheduler.init(a, wf, graph, 2);
    const j0 = (try sched.next(a)).?;
    try testing.expectEqualStrings("cached_step", j0.node.id);
    _ = try sched.completeCached(a, j0.index, "cached-answer", "gpt-4o");
    try testing.expectEqual(@as(?[]const u8, null), sched.budget_exceeded);

    const j1 = (try sched.next(a)).?;
    try testing.expectEqualStrings("heavy_step", j1.node.id);
    _ = try sched.complete(a, j1.index, .{
        .output = "expensive",
        .usage = .{ .model = "gpt-4o", .input_tokens = 80, .output_tokens = 30 },
    });
    try testing.expect(sched.budget_exceeded != null);
    try testing.expect(std.mem.indexOf(u8, sched.budget_exceeded.?, "max_total_tokens budget exceeded (110 > 100)") != null);
    try testing.expectEqual(null, try sched.next(a));
    try testing.expect(sched.isDone());

    const rep = try sched.finish(a);
    try testing.expect(!rep.succeeded());
    try testing.expect(!rep.canceled);
    try testing.expectEqual(@as(usize, 0), rep.failed);
    try testing.expectEqual(@as(usize, 1), rep.skipped);
    try testing.expectEqual(@as(usize, 0), rep.condition_skipped);
    try testing.expectEqual(@as(usize, 1), rep.cached);
    try testing.expectEqual(@as(u64, 80), rep.total_input_tokens);
    try testing.expectEqual(@as(u64, 30), rep.total_output_tokens);
    try testing.expectEqualStrings(sched.budget_exceeded.?, rep.budget_exceeded.?);

    // 2. Retry suppression when failed attempt exhausts max_input_tokens
    const retry_wf: workflow.Workflow = .{
        .name = "retry-budget",
        .budget = .{ .max_input_tokens = 25 },
        .nodes = &.{
            .{ .id = "flaky", .type = "llm", .retry = .{ .max_attempts = 3, .backoff_ms = 10 } },
        },
    };
    const retry_graph = try makeGraph(a, retry_wf);
    var retry_sched = try Scheduler.init(a, retry_wf, retry_graph, 1);
    const rj = (try retry_sched.next(a)).?;
    const comp = try retry_sched.completeOutcome(a, rj.index, .{
        .failure = "rate limit",
        .usage = .{ .input_tokens = 30 },
    });
    try testing.expect(comp == .finished);
    try testing.expect(retry_sched.isDone());
    const retry_rep = try retry_sched.finish(a);
    try testing.expect(!retry_rep.succeeded());
    try testing.expect(std.mem.indexOf(u8, retry_rep.budget_exceeded.?, "max_input_tokens budget exceeded (30 > 25)") != null);

    // 3. Wave 395: resumeFrom trips budget_exceeded upfront if seeded checkpoint already exceeds budget
    var diag: []const u8 = "";
    var resumed = try Scheduler.init(a, wf, graph, 2);
    try resumed.resumeFrom(a, &.{
        .{
            .node = "cached_step",
            .status = .succeeded,
            .output = "seeded-a",
            .usage = .{ .input_tokens = 90, .output_tokens = 25 },
        },
    }, &diag);
    try testing.expect(resumed.budget_exceeded != null);
    try testing.expectEqual(null, try resumed.next(a));
    try testing.expect(resumed.isDone());
    const resumed_rep = try resumed.finish(a);
    try testing.expect(!resumed_rep.succeeded());
    try testing.expectEqual(@as(usize, 2), resumed_rep.skipped);
    try testing.expect(std.mem.indexOf(u8, resumed_rep.budget_exceeded.?, "115 > 100") != null);
}

test "evalPredicateValue evaluates starts_with, ends_with, and is_empty across scalars, JSON containers, and missing pointers" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Raw scalars
    try testing.expect(try evalPredicateValue(a, true, "OK:done", null, .{ .starts_with = "OK:" }));
    try testing.expect(!try evalPredicateValue(a, true, "ERR:fail", null, .{ .starts_with = "OK:" }));
    try testing.expect(try evalPredicateValue(a, true, "file.json", null, .{ .ends_with = ".json" }));
    try testing.expect(!try evalPredicateValue(a, false, "OK:done", null, .{ .starts_with = "OK:" }));
    try testing.expect(try evalPredicateValue(a, false, "", null, .{ .is_empty = true }));
    try testing.expect(try evalPredicateValue(a, true, "", null, .{ .is_empty = true }));
    try testing.expect(try evalPredicateValue(a, true, "\"\"", null, .{ .is_empty = true }));
    try testing.expect(!try evalPredicateValue(a, true, "   ", null, .{ .is_empty = true }));
    try testing.expect(try evalPredicateValue(a, true, "[]", null, .{ .is_empty = true }));
    try testing.expect(try evalPredicateValue(a, true, "{}", null, .{ .is_empty = true }));
    try testing.expect(try evalPredicateValue(a, true, "null", null, .{ .is_empty = true }));
    try testing.expect(!try evalPredicateValue(a, true, "[1]", null, .{ .is_empty = true }));
    try testing.expect(!try evalPredicateValue(a, true, "false", null, .{ .is_empty = true }));
    try testing.expect(!try evalPredicateValue(a, true, "0", null, .{ .is_empty = true }));

    // JSON pointers
    const doc = "{\"msg\":\"ALERT:high\",\"arr\":[],\"obj\":{},\"full\":{\"k\":1},\"nil\":null,\"num\":42}";
    try testing.expect(try evalPredicateValue(a, true, doc, "/msg", .{ .starts_with = "ALERT:" }));
    try testing.expect(try evalPredicateValue(a, true, doc, "/msg", .{ .ends_with = ":high" }));
    try testing.expect(try evalPredicateValue(a, true, doc, "/arr", .{ .is_empty = true }));
    try testing.expect(try evalPredicateValue(a, true, doc, "/obj", .{ .is_empty = true }));
    try testing.expect(try evalPredicateValue(a, true, doc, "/nil", .{ .is_empty = true }));
    try testing.expect(try evalPredicateValue(a, true, doc, "/missing", .{ .is_empty = true }));
    try testing.expect(try evalPredicateValue(a, true, doc, "/full", .{ .is_empty = false }));
    try testing.expect(try evalPredicateValue(a, true, doc, "/num", .{ .is_empty = false }));
}

test "on_error fallback recovers after retries exhaust, round-trips checkpoints, and suppresses recovery on cancel or max_duration_ms budget" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf: workflow.Workflow = .{
        .name = "fallback-dag",
        .budget = .{ .max_duration_ms = 500 },
        .nodes = &.{
            .{
                .id = "fetch",
                .type = "http",
                .retry = .{ .max_attempts = 2, .backoff_ms = 10 },
                .on_error = .{ .fallback = "{\"degraded\":true}" },
            },
            .{
                .id = "consume",
                .type = "template",
                .depends_on = &.{"fetch"},
            },
        },
        .outputs = &.{
            .{ .name = "out", .node = "consume" },
        },
    };
    const graph = try makeGraph(a, wf);
    var sched = try Scheduler.init(a, wf, graph, 2);

    // Attempt 1 fails -> schedules retry (does NOT trigger fallback early!)
    const j1 = (try sched.next(a)).?;
    const c1 = try sched.completeOutcome(a, j1.index, .{ .failure = "503 unavailable" });
    try testing.expect(c1 == .retry);
    try testing.expect(try sched.releaseRetry(a, j1.index));

    // Attempt 2 exhausts retry -> triggers on_error: fallback!
    const j2 = (try sched.next(a)).?;
    try sched.noteElapsedMs(a, 120);
    const c2 = try sched.completeOutcome(a, j2.index, .{
        .failure = "503 still down",
        .usage = .{ .input_tokens = 12, .output_tokens = 4 },
    });
    try testing.expect(c2 == .finished);
    try testing.expectEqual(Status.succeeded, c2.finished.status);
    try testing.expect(c2.finished.fallback_used);
    try testing.expectEqualStrings("{\"degraded\":true}", c2.finished.output);
    try testing.expectEqualStrings("503 still down", c2.finished.@"error");
    try testing.expectEqual(@as(u32, 2), c2.finished.attempts);

    // Checkpoint round-trip preserves fallback_used and resumeFrom counts fallbacks_used!
    const cp = try sched.checkpoint(a);
    const cp_json = try std.json.Stringify.valueAlloc(a, cp, .{});
    try testing.expect(std.mem.indexOf(u8, cp_json, "\"fallback_used\":true") != null);
    var diag: []const u8 = "";
    const parsed_cp = try parseCheckpoint(a, cp_json, &diag);
    try testing.expectEqual(@as(usize, 1), parsed_cp.len);
    try testing.expect(parsed_cp[0].fallback_used);

    var resumed = try Scheduler.init(a, wf, graph, 2);
    try resumed.resumeFrom(a, parsed_cp, &diag);
    const r_consume = (try resumed.next(a)).?;
    try testing.expectEqualStrings("consume", r_consume.node.id);
    try testing.expectEqualStrings("{\"degraded\":true}", r_consume.inputs[0].output);
    _ = try resumed.complete(a, r_consume.index, .{ .output = "handled-degraded" });
    const resumed_rep = try resumed.finish(a);
    try testing.expect(resumed_rep.succeeded());
    try testing.expectEqual(@as(usize, 1), resumed_rep.fallbacks_used);
    try testing.expectEqualStrings("handled-degraded", resumed_rep.outputs[0].value);

    // Wave 497: once max_duration_ms trips budget_exceeded, on_error: fallback does NOT mask failure!
    var over_sched = try Scheduler.init(a, wf, graph, 2);
    const oj = (try over_sched.next(a)).?;
    try over_sched.noteElapsedMs(a, 600);
    try testing.expect(over_sched.budget_exceeded != null);
    try testing.expect(std.mem.indexOf(u8, over_sched.budget_exceeded.?, "max_duration_ms budget exceeded (600ms > 500ms)") != null);
    const oc = try over_sched.completeOutcome(a, oj.index, .{ .failure = "canceled" });
    try testing.expect(oc == .finished);
    try testing.expectEqual(Status.failed, oc.finished.status);
    try testing.expect(!oc.finished.fallback_used);
    const over_rep = try over_sched.finish(a);
    try testing.expect(!over_rep.succeeded());
    try testing.expectEqual(@as(usize, 0), over_rep.fallbacks_used);
    try testing.expectEqual(@as(usize, 1), over_rep.failed);
    try testing.expectEqual(@as(usize, 1), over_rep.skipped);
}
