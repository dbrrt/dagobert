//! Declarative offline workflow evaluation & regression suite runner.
//!
//! Decodes `.eval.yaml` suites, validates all case `inputs`, `mocks`,
//! `expect.node_status`, and `expect.outputs` cross-references upfront before
//! running any case, overlays deterministic offline mocks over node execution
//! without reading environment secrets, and evaluates structured assertions
//! identically across native (`Engine` + `std.Io`) and WASM (`Scheduler`).

const std = @import("std");
const Cache = @import("Cache.zig");
const dag = @import("dag.zig");
const Engine = @import("Engine.zig");
const Executor = @import("Executor.zig");
const Scheduler = @import("Scheduler.zig");
const workflow = @import("workflow.zig");
const yaml = @import("yaml.zig");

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

const Io = std.Io;
const Allocator = std.mem.Allocator;

pub const Format = enum {
    text,
    json,
};

pub fn parseFormat(s: []const u8) ?Format {
    return std.meta.stringToEnum(Format, s);
}

pub const Error = error{
    InvalidSuite,
    InvalidWorkflow,
    OutOfMemory,
};

/// Deterministic offline outcome substituted for a mocked node ID.
pub const NodeMock = struct {
    output: []const u8 = "",
    failure: ?[]const u8 = null,
    usage: Executor.Usage = .{},
    duration_ms: ?u64 = null,
};

pub const NamedMock = struct {
    node: []const u8,
    mock: NodeMock,
};

pub const NodeStatusAssertion = struct {
    node: []const u8,
    status: Scheduler.Status,
};

pub const NodeFallbackAssertion = struct {
    node: []const u8,
    fallback_used: bool,
};

pub const OutputAssertion = struct {
    output: []const u8,
    pointer: ?[]const u8 = null,
    op: workflow.WhenOp,
};

pub const BudgetExpectation = union(enum) {
    flag: bool,
    contains: []const u8,
};

pub const Expectation = struct {
    succeeded: ?bool = null,
    budget_exceeded: ?BudgetExpectation = null,
    max_total_tokens: ?u64 = null,
    max_duration_ms: ?u64 = null,
    fallbacks_used: ?usize = null,
    node_status: []const NodeStatusAssertion = &.{},
    node_fallback: []const NodeFallbackAssertion = &.{},
    outputs: []const OutputAssertion = &.{},
};

pub const max_matrix_combinations: usize = 256;

pub const MatrixValue = struct {
    scalar: []const u8,
    json: std.json.Value,
};

pub const MatrixAxis = struct {
    key: []const u8,
    values: []const MatrixValue,
};

pub const CaseMatrix = []const MatrixAxis;

pub const SuiteDefaults = struct {
    inputs: std.json.ObjectMap = .empty,
    mocks: []const NamedMock = &.{},
    expect: ?Expectation = null,
};

pub const Options = struct {
    /// Optional substring filter matched against expanded case names AFTER full-suite upfront validation.
    filter: ?[]const u8 = null,
};

pub const Case = struct {
    name: []const u8,
    description: []const u8 = "",
    inputs: std.json.ObjectMap = .empty,
    mocks: []const NamedMock = &.{},
    expect: Expectation = .{ .succeeded = true },
};

pub const Suite = struct {
    name: []const u8 = "",
    description: []const u8 = "",
    workflow: ?[]const u8 = null,
    share_cache: bool = false,
    defaults: SuiteDefaults = .{},
    cases: []const Case,
};

pub const AssertionFailure = struct {
    kind: []const u8,
    target: ?[]const u8 = null,
    pointer: ?[]const u8 = null,
    expected: []const u8,
    actual: []const u8,
    message: []const u8,

    pub fn jsonStringify(f: AssertionFailure, jw: anytype) !void {
        try jw.beginObject();
        try jw.objectField("kind");
        try jw.write(f.kind);
        if (f.target) |t| {
            try jw.objectField("target");
            try jw.write(t);
        }
        if (f.pointer) |p| {
            try jw.objectField("pointer");
            try jw.write(p);
        }
        try jw.objectField("expected");
        try jw.write(f.expected);
        try jw.objectField("actual");
        try jw.write(f.actual);
        try jw.objectField("message");
        try jw.write(f.message);
        try jw.endObject();
    }
};

pub const CaseReport = struct {
    name: []const u8,
    passed: bool,
    succeeded: bool,
    duration_us: u64 = 0,
    failed: usize = 0,
    skipped: usize = 0,
    condition_skipped: usize = 0,
    cached: usize = 0,
    fallbacks_used: usize = 0,
    budget_exceeded: ?[]const u8 = null,
    total_input_tokens: u64 = 0,
    total_output_tokens: u64 = 0,
    total_tokens: u64 = 0,
    outputs: []const Scheduler.NamedOutput = &.{},
    results: []const Scheduler.Result = &.{},
    failures: []const AssertionFailure = &.{},

    pub fn jsonStringify(cr: CaseReport, jw: anytype) !void {
        try jw.beginObject();
        try jw.objectField("name");
        try jw.write(cr.name);
        try jw.objectField("passed");
        try jw.write(cr.passed);
        try jw.objectField("succeeded");
        try jw.write(cr.succeeded);
        try jw.objectField("duration_us");
        try jw.write(cr.duration_us);
        try jw.objectField("failed");
        try jw.write(cr.failed);
        try jw.objectField("skipped");
        try jw.write(cr.skipped);
        try jw.objectField("condition_skipped");
        try jw.write(cr.condition_skipped);
        try jw.objectField("cached");
        try jw.write(cr.cached);
        try jw.objectField("fallbacks_used");
        try jw.write(cr.fallbacks_used);
        try jw.objectField("budget_exceeded");
        try jw.write(cr.budget_exceeded);
        try jw.objectField("total_input_tokens");
        try jw.write(cr.total_input_tokens);
        try jw.objectField("total_output_tokens");
        try jw.write(cr.total_output_tokens);
        try jw.objectField("total_tokens");
        try jw.write(cr.total_tokens);
        try jw.objectField("outputs");
        try jw.beginObject();
        for (cr.outputs) |out| {
            try jw.objectField(out.name);
            try jw.write(out.value);
        }
        try jw.endObject();
        try jw.objectField("results");
        try jw.write(cr.results);
        try jw.objectField("failures");
        try jw.write(cr.failures);
        try jw.endObject();
    }
};

pub const SuiteReport = struct {
    suite: []const u8,
    workflow: []const u8,
    share_cache: bool = false,
    passed: bool,
    total_cases: usize,
    passed_cases: usize,
    failed_cases: usize,
    fallbacks_used: usize = 0,
    duration_us: u64 = 0,
    cases: []const CaseReport,
};

/// Decodes and validates a single YAML evaluation suite. Rejects unknown
/// fields, duplicate case names (before and after `matrix` expansion),
/// unknown `{{matrix.<axis>}}` placeholders, `> 256` matrix combinations per
/// case, and empty case lists before running anything.
pub fn parseSuite(arena: Allocator, source: []const u8, diag: *[]const u8) error{ InvalidSuite, OutOfMemory }!Suite {
    const decoder: SuiteDecoder = .{ .arena = arena, .diag = diag };
    const root = yaml.parse(arena, source, diag) catch |err| switch (err) {
        error.InvalidYaml => return error.InvalidSuite,
        error.OutOfMemory => |e| return e,
    } orelse return decoder.fail("eval suite is empty", .{});

    var suite: Suite = .{ .cases = &.{} };
    var raw_defaults: SuiteDecoder.RawDefaults = .{};
    var raw_cases: []const SuiteDecoder.RawCase = &.{};
    var saw_cases = false;

    const Field = enum { name, description, workflow, share_cache, defaults, cases };
    for (try decoder.mapping(root, "eval suite")) |entry| {
        switch (std.meta.stringToEnum(Field, entry.key) orelse
            return decoder.unknownField(entry, "eval suite")) {
            .name => {
                const s = try decoder.nonEmptyString(entry.node, "name");
                suite.name = s;
            },
            .description => {
                suite.description = try decoder.string(entry.node, "description");
            },
            .workflow => {
                if (entry.node.value != .null) {
                    suite.workflow = try decoder.nonEmptyString(entry.node, "workflow");
                }
            },
            .share_cache => {
                if (entry.node.value != .bool) {
                    return decoder.fail("line {d}: share_cache must be a boolean", .{entry.node.line});
                }
                suite.share_cache = entry.node.value.bool;
            },
            .defaults => {
                if (entry.node.value != .null) {
                    raw_defaults = try decoder.suiteDefaults(entry.node);
                    suite.defaults = try raw_defaults.toPublic(arena);
                }
            },
            .cases => {
                saw_cases = true;
                if (entry.node.data != .sequence or entry.node.data.sequence.len == 0) {
                    return decoder.fail("line {d}: cases must be a non-empty list", .{entry.node.line});
                }
                const items = entry.node.data.sequence;
                const parsed = try arena.alloc(SuiteDecoder.RawCase, items.len);
                for (items, parsed) |item, *dst| {
                    dst.* = try decoder.oneRawCase(item);
                }
                raw_cases = parsed;
            },
        }
    }

    if (!saw_cases or raw_cases.len == 0) {
        return decoder.fail("eval suite has no cases", .{});
    }

    var expanded: std.ArrayList(Case) = .empty;
    for (raw_cases) |rc| {
        try decoder.expandRawCase(raw_defaults, rc, &expanded);
    }
    suite.cases = expanded.items;
    return suite;
}

/// Validates upfront that every case's `inputs` conform to `wf.inputs`, every
/// `mocks`, `expect.node_status`, and `expect.node_fallback` node ID exists in
/// `wf.nodes`, and every `expect.outputs` key is declared in `wf.outputs`.
pub fn validateSuiteAgainstWorkflow(
    arena: Allocator,
    suite: Suite,
    wf: workflow.Workflow,
    diag: *[]const u8,
) error{ InvalidSuite, OutOfMemory }!void {
    for (suite.cases) |c| {
        var sub_diag: []const u8 = "";
        _ = workflow.resolveInputsJson(arena, wf.inputs, c.inputs, &sub_diag) catch |err| switch (err) {
            error.InvalidWorkflow => {
                diag.* = try std.fmt.allocPrint(arena, "case \"{s}\": {s}", .{ c.name, sub_diag });
                return error.InvalidSuite;
            },
            error.OutOfMemory => |oom| return oom,
        };

        for (c.mocks) |m| {
            if (!workflowHasNode(wf, m.node)) {
                diag.* = try std.fmt.allocPrint(
                    arena,
                    "case \"{s}\": mock references unknown node \"{s}\"",
                    .{ c.name, m.node },
                );
                return error.InvalidSuite;
            }
        }

        for (c.expect.node_status) |ns| {
            if (!workflowHasNode(wf, ns.node)) {
                diag.* = try std.fmt.allocPrint(
                    arena,
                    "case \"{s}\": expect.node_status references unknown node \"{s}\"",
                    .{ c.name, ns.node },
                );
                return error.InvalidSuite;
            }
        }

        for (c.expect.node_fallback) |nf| {
            if (!workflowHasNode(wf, nf.node)) {
                diag.* = try std.fmt.allocPrint(
                    arena,
                    "case \"{s}\": expect.node_fallback references unknown node \"{s}\"",
                    .{ c.name, nf.node },
                );
                return error.InvalidSuite;
            }
        }

        for (c.expect.outputs) |oa| {
            if (!workflowHasOutput(wf, oa.output)) {
                diag.* = try std.fmt.allocPrint(
                    arena,
                    "case \"{s}\": expect.outputs references undeclared workflow output \"{s}\"",
                    .{ c.name, oa.output },
                );
                return error.InvalidSuite;
            }
        }
    }
}

/// Evaluates `expect` assertions against a completed `Scheduler.Report`,
/// returning all failed assertions in declaration order (empty slice on pass).
pub fn evaluateReport(
    arena: Allocator,
    expect: Expectation,
    report: Scheduler.Report,
) Allocator.Error![]const AssertionFailure {
    var failures: std.ArrayList(AssertionFailure) = .empty;

    if (expect.succeeded) |want_succeeded| {
        const actual_succeeded = report.succeeded();
        if (actual_succeeded != want_succeeded) {
            const expected_str = if (want_succeeded) "true" else "false";
            const actual_str = if (actual_succeeded) "true" else "false";
            const msg = if (want_succeeded) blk: {
                if (report.budget_exceeded) |reason| {
                    break :blk try std.fmt.allocPrint(
                        arena,
                        "expected workflow to succeed, but token budget was exceeded ({s})",
                        .{reason},
                    );
                }
                break :blk try std.fmt.allocPrint(
                    arena,
                    "expected workflow to succeed, but run finished with {d} failed and {d} skipped node(s)",
                    .{ report.failed, report.skipped },
                );
            } else "expected workflow to fail (succeeded: false), but workflow succeeded";

            try failures.append(arena, .{
                .kind = "succeeded",
                .expected = expected_str,
                .actual = actual_str,
                .message = msg,
            });
        }
    }

    if (expect.budget_exceeded) |be| {
        switch (be) {
            .flag => |want_exceeded| {
                const actual_exceeded = report.budget_exceeded != null;
                if (actual_exceeded != want_exceeded) {
                    const expected_str = if (want_exceeded) "true" else "false";
                    const actual_str = if (report.budget_exceeded) |r|
                        try std.fmt.allocPrint(arena, "true ({s})", .{r})
                    else
                        "false";
                    const msg = if (want_exceeded)
                        "expected token budget to be exceeded, but it was not"
                    else
                        try std.fmt.allocPrint(
                            arena,
                            "expected token budget not to be exceeded, got: {s}",
                            .{report.budget_exceeded.?},
                        );
                    try failures.append(arena, .{
                        .kind = "budget_exceeded",
                        .expected = expected_str,
                        .actual = actual_str,
                        .message = msg,
                    });
                }
            },
            .contains => |needle| {
                const matched = if (report.budget_exceeded) |r|
                    std.mem.indexOf(u8, r, needle) != null
                else
                    false;
                if (!matched) {
                    const expected_str = try std.fmt.allocPrint(arena, "contains \"{s}\"", .{needle});
                    const actual_str = report.budget_exceeded orelse "false";
                    const msg = try std.fmt.allocPrint(
                        arena,
                        "expected budget_exceeded containing \"{s}\", got {s}",
                        .{ needle, report.budget_exceeded orelse "none" },
                    );
                    try failures.append(arena, .{
                        .kind = "budget_exceeded",
                        .expected = expected_str,
                        .actual = actual_str,
                        .message = msg,
                    });
                }
            },
        }
    }

    if (expect.max_total_tokens) |cap| {
        const total = report.total_input_tokens +| report.total_output_tokens;
        if (total > cap) {
            try failures.append(arena, .{
                .kind = "max_total_tokens",
                .expected = try std.fmt.allocPrint(arena, "<= {d}", .{cap}),
                .actual = try std.fmt.allocPrint(arena, "{d}", .{total}),
                .message = try std.fmt.allocPrint(
                    arena,
                    "expected total tokens <= {d}, got {d} ({d} input + {d} output)",
                    .{ cap, total, report.total_input_tokens, report.total_output_tokens },
                ),
            });
        }
    }

    if (expect.max_duration_ms) |cap_ms| {
        if (report.elapsed_ms > cap_ms) {
            try failures.append(arena, .{
                .kind = "max_duration_ms",
                .expected = try std.fmt.allocPrint(arena, "<= {d}ms", .{cap_ms}),
                .actual = try std.fmt.allocPrint(arena, "{d}ms", .{report.elapsed_ms}),
                .message = try std.fmt.allocPrint(
                    arena,
                    "expected duration <= {d}ms, got {d}ms",
                    .{ cap_ms, report.elapsed_ms },
                ),
            });
        }
    }

    if (expect.fallbacks_used) |want_fb| {
        if (report.fallbacks_used != want_fb) {
            try failures.append(arena, .{
                .kind = "fallbacks_used",
                .expected = try std.fmt.allocPrint(arena, "{d}", .{want_fb}),
                .actual = try std.fmt.allocPrint(arena, "{d}", .{report.fallbacks_used}),
                .message = try std.fmt.allocPrint(
                    arena,
                    "expected fallbacks_used == {d}, got {d}",
                    .{ want_fb, report.fallbacks_used },
                ),
            });
        }
    }

    for (expect.node_status) |ns| {
        const maybe_res = findNodeResult(report.results, ns.node);
        const actual_status: Scheduler.Status = if (maybe_res) |r| r.status else .skipped;
        if (actual_status != ns.status) {
            const msg = if (maybe_res != null and maybe_res.?.@"error".len > 0)
                try std.fmt.allocPrint(
                    arena,
                    "node \"{s}\": expected status {s}, got {s} ({s})",
                    .{ ns.node, @tagName(ns.status), @tagName(actual_status), maybe_res.?.@"error" },
                )
            else
                try std.fmt.allocPrint(
                    arena,
                    "node \"{s}\": expected status {s}, got {s}",
                    .{ ns.node, @tagName(ns.status), @tagName(actual_status) },
                );
            try failures.append(arena, .{
                .kind = "node_status",
                .target = ns.node,
                .expected = @tagName(ns.status),
                .actual = @tagName(actual_status),
                .message = msg,
            });
        }
    }

    for (expect.node_fallback) |nf| {
        const maybe_res = findNodeResult(report.results, nf.node);
        const actual_fb = if (maybe_res) |r| r.fallback_used else false;
        if (actual_fb != nf.fallback_used) {
            const expected_str = if (nf.fallback_used) "true" else "false";
            const actual_str = if (actual_fb) "true" else "false";
            const msg = try std.fmt.allocPrint(
                arena,
                "node \"{s}\": expected fallback_used == {s}, got {s}",
                .{ nf.node, expected_str, actual_str },
            );
            try failures.append(arena, .{
                .kind = "node_fallback",
                .target = nf.node,
                .expected = expected_str,
                .actual = actual_str,
                .message = msg,
            });
        }
    }

    for (expect.outputs) |oa| {
        var present = false;
        var raw_val: []const u8 = "";
        for (report.outputs) |entry| {
            if (std.mem.eql(u8, entry.name, oa.output)) {
                present = true;
                raw_val = entry.value;
                break;
            }
        }
        const matched = try Scheduler.evalPredicateValue(arena, present, raw_val, oa.pointer, oa.op);
        if (!matched) {
            const expected_str = try formatWhenOp(arena, oa.op);
            const actual_str = try describeActualValue(arena, present, raw_val, oa.pointer);
            const msg = if (oa.pointer) |ptr|
                try std.fmt.allocPrint(
                    arena,
                    "output \"{s}\" pointer \"{s}\": expected {s}, got {s}",
                    .{ oa.output, ptr, expected_str, actual_str },
                )
            else
                try std.fmt.allocPrint(
                    arena,
                    "output \"{s}\": expected {s}, got {s}",
                    .{ oa.output, expected_str, actual_str },
                );
            try failures.append(arena, .{
                .kind = "output",
                .target = oa.output,
                .pointer = oa.pointer,
                .expected = expected_str,
                .actual = actual_str,
                .message = msg,
            });
        }
    }

    return failures.items;
}

const MockOverlayCtx = struct {
    base: ?Executor,
    mocks: []const NamedMock,

    const vtable: Executor.VTable = .{
        .validate = validateFn,
        .validateReferences = validateReferencesFn,
        .execute = executeFn,
    };

    fn executor(self: *const MockOverlayCtx) Executor {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn validateFn(ptr: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
        const self: *const MockOverlayCtx = @ptrCast(@alignCast(ptr.?));
        if (self.base) |b| return b.validate(arena, with);
        return null;
    }

    fn validateReferencesFn(
        ptr: ?*const anyopaque,
        arena: Allocator,
        with: std.json.ObjectMap,
        refs: Executor.References,
    ) Allocator.Error!?[]const u8 {
        const self: *const MockOverlayCtx = @ptrCast(@alignCast(ptr.?));
        if (self.base) |b| return b.validateReferences(arena, with, refs);
        return null;
    }

    fn executeFn(
        ptr: ?*const anyopaque,
        arena: Allocator,
        io: Io,
        request: Executor.Request,
    ) Executor.ExecuteError!Executor.Outcome {
        try io.checkCancel();
        const self: *const MockOverlayCtx = @ptrCast(@alignCast(ptr.?));
        if (findMock(self.mocks, request.node_id)) |m| {
            return .{
                .output = m.output,
                .failure = m.failure,
                .usage = m.usage,
            };
        }
        const base = self.base orelse return .{
            .failure = try std.fmt.allocPrint(
                arena,
                "node \"{s}\" has no executor and no mock configured",
                .{request.node_id},
            ),
        };
        return base.execute(arena, io, request);
    }
};

/// Validates `wf` and `suite` upfront, then executes every case using `base_engine`
/// with deterministic per-case `mocks` overlaid onto executors. Supports
/// `share_cache: true` across cases and records per-case microsecond duration.
pub fn runNative(
    arena: Allocator,
    io: Io,
    base_engine: Engine,
    wf: workflow.Workflow,
    suite: Suite,
    diag: *[]const u8,
) Error!SuiteReport {
    return runNativeOptions(arena, io, base_engine, wf, suite, .{}, diag);
}

pub fn runNativeOptions(
    arena: Allocator,
    io: Io,
    base_engine: Engine,
    wf: workflow.Workflow,
    suite: Suite,
    options: Options,
    diag: *[]const u8,
) Error!SuiteReport {
    try validateNativeWorkflowUpfront(arena, base_engine, wf, suite, diag);
    try validateSuiteAgainstWorkflow(arena, suite, wf, diag);

    const selected = try filterCases(arena, suite.cases, options.filter);

    var shared_cache: ?Cache = if (suite.share_cache) Cache.init(arena) else null;
    defer if (shared_cache) |*sc| sc.deinit();

    const suite_start: Io.Timestamp = .now(io, .awake);
    const case_reports = try arena.alloc(CaseReport, selected.len);
    var passed_cases: usize = 0;
    var total_fallbacks: usize = 0;

    for (selected, case_reports) |c, *dst| {
        var case_arena: std.heap.ArenaAllocator = .init(arena);
        defer case_arena.deinit();
        const ca = case_arena.allocator();

        const use_sim_clock = hasSimulatedDuration(c.mocks);
        const sim_table: ?[]const ?u64 = if (use_sim_clock)
            try buildSimulatedDurationTable(ca, wf, c.mocks)
        else
            null;

        const case_executors = try buildMockedExecutorMap(ca, base_engine.executors, wf, c.mocks);
        const case_engine: Engine = .{
            .executors = case_executors,
            .concurrency = if (use_sim_clock) 1 else base_engine.concurrency,
            .logger = base_engine.logger,
        };

        const case_start: Io.Timestamp = .now(io, .awake);
        var run_diag: []const u8 = "";
        const report = case_engine.runOptions(ca, io, wf, .{
            .inputs = c.inputs,
            .cache = if (shared_cache) |*sc| sc else null,
            .simulated_node_duration_ms = sim_table,
        }, &run_diag) catch |err| switch (err) {
            error.InvalidWorkflow => {
                diag.* = try arena.dupe(u8, run_diag);
                return error.InvalidWorkflow;
            },
            error.InvalidCheckpoint => unreachable,
            error.OutOfMemory => return error.OutOfMemory,
        };
        const dur_us = if (use_sim_clock) report.elapsed_ms *| 1000 else elapsedUs(io, case_start);

        const failures = try evaluateReport(ca, c.expect, report);
        const cloned = try cloneCaseReport(arena, c.name, dur_us, report, failures);
        if (cloned.passed) passed_cases += 1;
        total_fallbacks += cloned.fallbacks_used;
        dst.* = cloned;
    }

    const total_dur_us = elapsedUs(io, suite_start);
    const failed_cases = selected.len - passed_cases;
    return .{
        .suite = if (suite.name.len > 0) suite.name else wf.name,
        .workflow = wf.name,
        .share_cache = suite.share_cache,
        .passed = failed_cases == 0,
        .total_cases = selected.len,
        .passed_cases = passed_cases,
        .failed_cases = failed_cases,
        .fallbacks_used = total_fallbacks,
        .duration_us = total_dur_us,
        .cases = case_reports,
    };
}

/// Pure sans-I/O evaluation runner for WASM and offline sandboxes. Executes all
/// portable zero-hop built-ins (`template`, `json`, `guard`, `coalesce`, `rank`,
/// `switch`, `chunk`, `aggregate`, `extract`, `map`) directly and requires `mocks`
/// entries for reachable external worker nodes (`llm`, `embed`, `http`, `shell`, or custom).
pub fn runPortable(
    arena: Allocator,
    wf: workflow.Workflow,
    suite: Suite,
    diag: *[]const u8,
) Error!SuiteReport {
    return runPortableOptions(arena, wf, suite, .{}, diag);
}

pub fn runPortableOptions(
    arena: Allocator,
    wf: workflow.Workflow,
    suite: Suite,
    options: Options,
    diag: *[]const u8,
) Error!SuiteReport {
    const graph = try validatePortableWorkflowUpfront(arena, wf, suite, diag);
    try validateSuiteAgainstWorkflow(arena, suite, wf, diag);
    try checkUnconditionalExternalMocks(arena, wf, graph, suite, diag);

    const selected = try filterCases(arena, suite.cases, options.filter);

    var shared_cache: ?Cache = if (suite.share_cache) Cache.init(arena) else null;
    defer if (shared_cache) |*sc| sc.deinit();

    const case_reports = try arena.alloc(CaseReport, selected.len);
    var passed_cases: usize = 0;
    var total_fallbacks: usize = 0;

    for (selected, case_reports) |c, *dst| {
        var case_arena: std.heap.ArenaAllocator = .init(arena);
        defer case_arena.deinit();
        const ca = case_arena.allocator();

        var input_diag: []const u8 = "";
        const wf_inputs = workflow.resolveInputsJson(ca, wf.inputs, c.inputs, &input_diag) catch |err| switch (err) {
            error.InvalidWorkflow => {
                diag.* = try std.fmt.allocPrint(arena, "case \"{s}\": {s}", .{ c.name, input_diag });
                return error.InvalidSuite;
            },
            error.OutOfMemory => return error.OutOfMemory,
        };

        const use_sim_clock = hasSimulatedDuration(c.mocks);
        var scheduler = try Scheduler.initWithInputs(ca, wf, graph, 1, wf_inputs);

        while (true) {
            while (scheduler.takeSkipped()) |_| {}

            const job = (try scheduler.next(ca)) orelse break;

            var cache_key: ?[]const u8 = null;
            if (job.node.cache) {
                if (shared_cache) |*sc| {
                    const key = try Cache.computeKey(ca, job.node.type, job.node.with, job.inputs, job.workflow_inputs);
                    if (sc.get(key)) |hit| {
                        _ = try scheduler.completeCached(ca, job.index, hit.output, hit.usage.model);
                        continue;
                    }
                    cache_key = key;
                }
            }

            const maybe_mock = findMock(c.mocks, job.node.id);
            const outcome: Executor.Outcome = if (maybe_mock) |m|
                .{
                    .output = m.output,
                    .failure = m.failure,
                    .usage = m.usage,
                }
            else if (isPortableBuiltin(job.node.type))
                try evalPortableBuiltin(ca, job.node.type, .{
                    .node_id = job.node.id,
                    .with = job.node.with,
                    .inputs = job.inputs,
                    .workflow_inputs = job.workflow_inputs,
                })
            else {
                diag.* = try std.fmt.allocPrint(
                    arena,
                    "case \"{s}\": external node \"{s}\" (type \"{s}\") requires a \"mocks\" entry for offline portable evaluation",
                    .{ c.name, job.node.id, job.node.type },
                );
                return error.InvalidSuite;
            };

            const sim_ms: u64 = if (maybe_mock) |m| (m.duration_ms orelse 0) else 0;
            try scheduler.noteSimulatedAttemptMs(ca, job.index, sim_ms);

            switch (try scheduler.completeOutcome(ca, job.index, outcome)) {
                .finished => |res| {
                    if (res.status == .succeeded and !res.fallback_used and job.node.cache) {
                        if (shared_cache) |*sc| {
                            if (cache_key) |key| {
                                try sc.put(.{
                                    .key = key,
                                    .node_type = job.node.type,
                                    .output = res.output,
                                    .usage = res.usage,
                                });
                            }
                        }
                    }
                },
                .retry => |r| {
                    scheduler.noteSimulatedRetryDelayMs(r.index, r.delay_ms);
                    _ = try scheduler.releaseRetry(ca, r.index);
                },
            }
        }

        while (scheduler.takeSkipped()) |_| {}
        const report = try scheduler.finish(ca);
        const failures = try evaluateReport(ca, c.expect, report);
        const dur_us: u64 = if (use_sim_clock) report.elapsed_ms *| 1000 else 0;
        const cloned = try cloneCaseReport(arena, c.name, dur_us, report, failures);
        if (cloned.passed) passed_cases += 1;
        total_fallbacks += cloned.fallbacks_used;
        dst.* = cloned;
    }

    const failed_cases = selected.len - passed_cases;
    return .{
        .suite = if (suite.name.len > 0) suite.name else wf.name,
        .workflow = wf.name,
        .share_cache = suite.share_cache,
        .passed = failed_cases == 0,
        .total_cases = selected.len,
        .passed_cases = passed_cases,
        .failed_cases = failed_cases,
        .fallbacks_used = total_fallbacks,
        .duration_us = 0,
        .cases = case_reports,
    };
}

/// Formats a `SuiteReport` as human-readable `text` (with `[PASS]`/`[FAIL]`
/// lines and assertion diffs) or indented `json`.
pub fn render(arena: Allocator, report: SuiteReport, format: Format) Allocator.Error![]const u8 {
    return switch (format) {
        .json => std.json.Stringify.valueAlloc(arena, report, .{ .whitespace = .indent_2 }),
        .text => renderText(arena, report),
    };
}

fn renderText(arena: Allocator, report: SuiteReport) Allocator.Error![]const u8 {
    var out: std.ArrayList(u8) = .empty;

    try out.print(arena, "eval suite: {s} (workflow: {s})\n", .{ report.suite, report.workflow });
    try out.print(
        arena,
        "cases: {d}/{d} passed, {d} failed",
        .{ report.passed_cases, report.total_cases, report.failed_cases },
    );
    if (report.share_cache) {
        try out.appendSlice(arena, " [share_cache]");
    }
    if (report.fallbacks_used > 0) {
        try out.print(arena, " [{d} fallback(s)]", .{report.fallbacks_used});
    }
    if (report.total_cases == 0) {
        try out.appendSlice(arena, " (no cases matched filter)");
    }
    if (report.duration_us > 0) {
        try out.print(arena, " ({d}us)", .{report.duration_us});
    }
    try out.append(arena, '\n');

    for (report.cases) |cr| {
        const badge = if (cr.passed) "PASS" else "FAIL";
        try out.print(arena, "  [{s}] {s} ({d} tokens", .{ badge, cr.name, cr.total_tokens });
        if (cr.cached > 0) {
            try out.print(arena, ", {d} cached", .{cr.cached});
        }
        if (cr.fallbacks_used > 0) {
            try out.print(arena, ", {d} fallback", .{cr.fallbacks_used});
        }
        if (cr.budget_exceeded != null) {
            try out.appendSlice(arena, ", budget exceeded");
        }
        if (cr.duration_us > 0) {
            try out.print(arena, ", {d}us", .{cr.duration_us});
        }
        try out.appendSlice(arena, ")\n");

        for (cr.failures) |f| {
            try out.print(arena, "    - {s}\n", .{f.message});
        }
    }

    try out.print(arena, "result: {s}\n", .{if (report.passed) "PASS" else "FAIL"});
    return out.items;
}

fn validateNativeWorkflowUpfront(
    arena: Allocator,
    base_engine: Engine,
    wf: workflow.Workflow,
    suite: Suite,
    diag: *[]const u8,
) Error!void {
    const vertices = try arena.alloc(dag.Node, wf.nodes.len);
    for (wf.nodes, vertices) |node, *v| v.* = .{ .id = node.id, .depends_on = node.depends_on };
    _ = dag.Graph.init(arena, vertices, diag) catch |err| switch (err) {
        error.InvalidGraph => return error.InvalidWorkflow,
        error.OutOfMemory => |oom| return oom,
    };
    try workflow.validateWhenCrossRefs(arena, wf, diag);
    try workflow.validateOutputCrossRefs(arena, wf, diag);

    for (wf.nodes) |node| {
        if (base_engine.executors.get(node.type)) |exec| {
            if (try exec.validate(arena, node.with)) |problem| {
                diag.* = try std.fmt.allocPrint(arena, "node \"{s}\": {s}", .{ node.id, problem });
                return error.InvalidWorkflow;
            }
            if (try exec.validateReferences(arena, node.with, .{ .inputs = wf.inputs, .depends_on = node.depends_on })) |problem| {
                diag.* = try std.fmt.allocPrint(arena, "node \"{s}\": {s}", .{ node.id, problem });
                return error.InvalidWorkflow;
            }
        } else {
            if (!mockedInEveryCase(suite, node.id)) {
                diag.* = try std.fmt.allocPrint(arena, "node \"{s}\" has unknown type \"{s}\"", .{ node.id, node.type });
                return error.InvalidWorkflow;
            }
        }
    }
}

fn validatePortableWorkflowUpfront(
    arena: Allocator,
    wf: workflow.Workflow,
    suite: Suite,
    diag: *[]const u8,
) Error!dag.Graph {
    const vertices = try arena.alloc(dag.Node, wf.nodes.len);
    for (wf.nodes, vertices) |node, *v| v.* = .{ .id = node.id, .depends_on = node.depends_on };
    const graph = dag.Graph.init(arena, vertices, diag) catch |err| switch (err) {
        error.InvalidGraph => return error.InvalidWorkflow,
        error.OutOfMemory => |oom| return oom,
    };
    try workflow.validateWhenCrossRefs(arena, wf, diag);
    try workflow.validateOutputCrossRefs(arena, wf, diag);

    for (wf.nodes) |node| {
        switch (try validateKnownBuiltinConfig(arena, node.type, node.with)) {
            .checked => |maybe_problem| {
                if (maybe_problem) |problem| {
                    diag.* = try std.fmt.allocPrint(arena, "node \"{s}\": {s}", .{ node.id, problem });
                    return error.InvalidWorkflow;
                }
                if (try validateKnownBuiltinReferences(arena, node.type, node.with, .{ .inputs = wf.inputs, .depends_on = node.depends_on })) |problem| {
                    diag.* = try std.fmt.allocPrint(arena, "node \"{s}\": {s}", .{ node.id, problem });
                    return error.InvalidWorkflow;
                }
            },
            .unknown => {
                if (!mockedInEveryCase(suite, node.id)) {
                    diag.* = try std.fmt.allocPrint(
                        arena,
                        "node \"{s}\" has unknown type \"{s}\" (add a \"mocks\" entry for offline portable evaluation)",
                        .{ node.id, node.type },
                    );
                    return error.InvalidWorkflow;
                }
            },
        }
    }
    return graph;
}

fn checkUnconditionalExternalMocks(
    arena: Allocator,
    wf: workflow.Workflow,
    graph: dag.Graph,
    suite: Suite,
    diag: *[]const u8,
) Error!void {
    // Track which nodes sit behind a conditional `when` gate (directly or transitively).
    const conditional = try arena.alloc(bool, wf.nodes.len);
    @memset(conditional, false);
    for (graph.order) |idx| {
        if (wf.nodes[idx].when != null) {
            conditional[idx] = true;
            continue;
        }
        for (graph.dependencies[idx]) |dep_idx| {
            if (conditional[dep_idx]) {
                conditional[idx] = true;
                break;
            }
        }
    }

    for (suite.cases, 0..) |c, case_idx| {
        for (wf.nodes, 0..) |node, node_idx| {
            if (isPortableBuiltin(node.type)) continue;
            if (findMock(c.mocks, node.id) != null) continue;
            if (conditional[node_idx]) continue;
            if (suite.share_cache and node.cache and case_idx > 0) continue;

            diag.* = try std.fmt.allocPrint(
                arena,
                "case \"{s}\": external node \"{s}\" (type \"{s}\") requires a \"mocks\" entry for offline portable evaluation",
                .{ c.name, node.id, node.type },
            );
            return error.InvalidSuite;
        }
    }
}

fn buildMockedExecutorMap(
    arena: Allocator,
    base_executors: std.StaticStringMap(Executor),
    wf: workflow.Workflow,
    mocks: []const NamedMock,
) Allocator.Error!std.StaticStringMap(Executor) {
    const KV = struct { []const u8, Executor };
    var kvs: std.ArrayList(KV) = .empty;

    for (wf.nodes) |node| {
        var seen = false;
        for (kvs.items) |existing| {
            if (std.mem.eql(u8, existing[0], node.type)) {
                seen = true;
                break;
            }
        }
        if (seen) continue;

        const ctx = try arena.create(MockOverlayCtx);
        ctx.* = .{
            .base = base_executors.get(node.type),
            .mocks = mocks,
        };
        try kvs.append(arena, .{ node.type, ctx.executor() });
    }

    return std.StaticStringMap(Executor).init(kvs.items, arena);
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

fn validateKnownBuiltinConfig(arena: Allocator, node_type: []const u8, with: std.json.ObjectMap) Allocator.Error!BuiltinCheck {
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

fn validateKnownBuiltinReferences(
    arena: Allocator,
    node_type: []const u8,
    with: std.json.ObjectMap,
    refs: Executor.References,
) Allocator.Error!?[]const u8 {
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

fn evalPortableBuiltin(arena: Allocator, node_type: []const u8, req: Executor.Request) Allocator.Error!Executor.Outcome {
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

fn cloneCaseReport(
    dst_arena: Allocator,
    case_name: []const u8,
    duration_us: u64,
    report: Scheduler.Report,
    failures: []const AssertionFailure,
) Allocator.Error!CaseReport {
    const results = try dst_arena.alloc(Scheduler.Result, report.results.len);
    for (report.results, results) |src, *dst| {
        dst.* = .{
            .node = try dst_arena.dupe(u8, src.node),
            .status = src.status,
            .output = if (src.output.len > 0) try dst_arena.dupe(u8, src.output) else "",
            .@"error" = if (src.@"error".len > 0) try dst_arena.dupe(u8, src.@"error") else "",
            .usage = .{
                .model = if (src.usage.model.len > 0) try dst_arena.dupe(u8, src.usage.model) else "",
                .input_tokens = src.usage.input_tokens,
                .output_tokens = src.usage.output_tokens,
            },
            .attempts = src.attempts,
            .cached = src.cached,
            .fallback_used = src.fallback_used,
        };
    }

    const outputs = try dst_arena.alloc(Scheduler.NamedOutput, report.outputs.len);
    for (report.outputs, outputs) |src, *dst| {
        dst.* = .{
            .name = try dst_arena.dupe(u8, src.name),
            .value = if (src.value.len > 0) try dst_arena.dupe(u8, src.value) else "",
        };
    }

    const cloned_failures = try dst_arena.alloc(AssertionFailure, failures.len);
    for (failures, cloned_failures) |src, *dst| {
        dst.* = .{
            .kind = try dst_arena.dupe(u8, src.kind),
            .target = if (src.target) |t| try dst_arena.dupe(u8, t) else null,
            .pointer = if (src.pointer) |p| try dst_arena.dupe(u8, p) else null,
            .expected = try dst_arena.dupe(u8, src.expected),
            .actual = try dst_arena.dupe(u8, src.actual),
            .message = try dst_arena.dupe(u8, src.message),
        };
    }

    return .{
        .name = try dst_arena.dupe(u8, case_name),
        .passed = cloned_failures.len == 0,
        .succeeded = report.succeeded(),
        .duration_us = duration_us,
        .failed = report.failed,
        .skipped = report.skipped,
        .condition_skipped = report.condition_skipped,
        .cached = report.cached,
        .fallbacks_used = report.fallbacks_used,
        .budget_exceeded = if (report.budget_exceeded) |b| try dst_arena.dupe(u8, b) else null,
        .total_input_tokens = report.total_input_tokens,
        .total_output_tokens = report.total_output_tokens,
        .total_tokens = report.total_input_tokens +| report.total_output_tokens,
        .outputs = outputs,
        .results = results,
        .failures = cloned_failures,
    };
}

fn elapsedUs(io: Io, start: Io.Timestamp) u64 {
    const ns = start.untilNow(io, .awake).toNanoseconds();
    return @intCast(@max(0, @divTrunc(ns, std.time.ns_per_us)));
}

fn workflowHasNode(wf: workflow.Workflow, id: []const u8) bool {
    for (wf.nodes) |n| {
        if (std.mem.eql(u8, n.id, id)) return true;
    }
    return false;
}

fn workflowHasOutput(wf: workflow.Workflow, name: []const u8) bool {
    for (wf.outputs) |out| {
        if (std.mem.eql(u8, out.name, name)) return true;
    }
    return false;
}

fn findMock(mocks: []const NamedMock, node_id: []const u8) ?NodeMock {
    for (mocks) |m| {
        if (std.mem.eql(u8, m.node, node_id)) return m.mock;
    }
    return null;
}

fn filterCases(
    arena: Allocator,
    cases: []const Case,
    maybe_filter: ?[]const u8,
) Allocator.Error![]const Case {
    const needle = maybe_filter orelse return cases;
    if (needle.len == 0) return cases;

    var list: std.ArrayList(Case) = .empty;
    for (cases) |c| {
        if (std.mem.indexOf(u8, c.name, needle) != null) {
            try list.append(arena, c);
        }
    }
    return list.items;
}

fn hasSimulatedDuration(mocks: []const NamedMock) bool {
    for (mocks) |m| {
        if (m.mock.duration_ms != null) return true;
    }
    return false;
}

fn buildSimulatedDurationTable(
    arena: Allocator,
    wf: workflow.Workflow,
    mocks: []const NamedMock,
) Allocator.Error![]const ?u64 {
    const table = try arena.alloc(?u64, wf.nodes.len);
    for (wf.nodes, table) |node, *dst| {
        dst.* = if (findMock(mocks, node.id)) |m| m.duration_ms else null;
    }
    return table;
}

fn mockedInEveryCase(suite: Suite, node_id: []const u8) bool {
    if (suite.cases.len == 0) return false;
    for (suite.cases) |c| {
        if (findMock(c.mocks, node_id) == null) return false;
    }
    return true;
}

fn findNodeResult(results: []const Scheduler.Result, node_id: []const u8) ?Scheduler.Result {
    for (results) |r| {
        if (std.mem.eql(u8, r.node, node_id)) return r;
    }
    return null;
}

fn formatWhenOp(arena: Allocator, op: workflow.WhenOp) Allocator.Error![]const u8 {
    return switch (op) {
        .equals => |s| std.fmt.allocPrint(arena, "== \"{s}\"", .{s}),
        .not_equals => |s| std.fmt.allocPrint(arena, "!= \"{s}\"", .{s}),
        .contains => |s| std.fmt.allocPrint(arena, "contains \"{s}\"", .{s}),
        .in => |items| blk: {
            var buf: std.ArrayList(u8) = .empty;
            try buf.appendSlice(arena, "in [");
            for (items, 0..) |item, idx| {
                if (idx > 0) try buf.appendSlice(arena, ", ");
                try buf.print(arena, "\"{s}\"", .{item});
            }
            try buf.append(arena, ']');
            break :blk buf.items;
        },
        .exists => |b| std.fmt.allocPrint(arena, "exists == {s}", .{if (b) "true" else "false"}),
        .gt => |n| std.fmt.allocPrint(arena, "> {d}", .{n}),
        .gte => |n| std.fmt.allocPrint(arena, ">= {d}", .{n}),
        .lt => |n| std.fmt.allocPrint(arena, "< {d}", .{n}),
        .lte => |n| std.fmt.allocPrint(arena, "<= {d}", .{n}),
        .starts_with => |s| std.fmt.allocPrint(arena, "starts_with \"{s}\"", .{s}),
        .ends_with => |s| std.fmt.allocPrint(arena, "ends_with \"{s}\"", .{s}),
        .is_empty => |b| std.fmt.allocPrint(arena, "is_empty == {s}", .{if (b) "true" else "false"}),
    };
}

fn describeActualValue(
    arena: Allocator,
    present: bool,
    raw_val: []const u8,
    pointer: ?[]const u8,
) Allocator.Error![]const u8 {
    if (!present) return "<missing>";
    if (pointer) |ptr| {
        const extracted = (try Scheduler.extractJsonPointer(arena, raw_val, ptr)) orelse return "<missing>";
        return std.json.Stringify.valueAlloc(arena, extracted, .{});
    }
    return std.fmt.allocPrint(arena, "\"{s}\"", .{raw_val});
}

const SuiteDecoder = struct {
    arena: Allocator,
    diag: *[]const u8,

    const DecodeError = error{ InvalidSuite, OutOfMemory };

    fn fail(d: SuiteDecoder, comptime fmt: []const u8, args: anytype) DecodeError {
        d.diag.* = try std.fmt.allocPrint(d.arena, fmt, args);
        return error.InvalidSuite;
    }

    fn unknownField(d: SuiteDecoder, entry: yaml.Node.Entry, parent: []const u8) DecodeError {
        return d.fail("line {d}: unknown field \"{s}\" in {s}", .{ entry.line, entry.key, parent });
    }

    fn mapping(d: SuiteDecoder, source: *const yaml.Node, what: []const u8) DecodeError![]const yaml.Node.Entry {
        if (source.value == .null) return &.{};
        if (source.data != .mapping) return d.fail("line {d}: {s} must be a mapping", .{ source.line, what });
        return source.data.mapping;
    }

    fn string(d: SuiteDecoder, source: *const yaml.Node, what: []const u8) DecodeError![]const u8 {
        if (source.value == .null) return "";
        if (source.data != .scalar) return d.fail("line {d}: {s} must be a string", .{ source.line, what });
        return source.data.scalar;
    }

    fn nonEmptyString(d: SuiteDecoder, source: *const yaml.Node, what: []const u8) DecodeError![]const u8 {
        if (source.value == .null or source.data != .scalar) {
            return d.fail("line {d}: {s} must be a non-empty string", .{ source.line, what });
        }
        const trimmed = std.mem.trim(u8, source.data.scalar, &std.ascii.whitespace);
        if (trimmed.len == 0) {
            return d.fail("line {d}: {s} must be a non-empty string", .{ source.line, what });
        }
        return source.data.scalar;
    }

    fn nonNullScalar(d: SuiteDecoder, source: *const yaml.Node, what: []const u8) DecodeError![]const u8 {
        if (source.value == .null or source.data != .scalar) {
            return d.fail("line {d}: {s} must be a non-null scalar", .{ source.line, what });
        }
        return source.data.scalar;
    }

    fn nonNegativeU64(d: SuiteDecoder, source: *const yaml.Node, what: []const u8) DecodeError!u64 {
        if (source.value != .integer or source.value.integer < 0) {
            return d.fail("line {d}: {s} must be a non-negative integer", .{ source.line, what });
        }
        return @intCast(source.value.integer);
    }

    fn finiteFloat(d: SuiteDecoder, source: *const yaml.Node, what: []const u8) DecodeError!f64 {
        const f: f64 = switch (source.value) {
            .integer => |n| @floatFromInt(n),
            .float => |n| n,
            else => return d.fail("line {d}: {s} must be a finite number", .{ source.line, what }),
        };
        if (!std.math.isFinite(f)) {
            return d.fail("line {d}: {s} must be a finite number", .{ source.line, what });
        }
        return f;
    }

    const RawMock = struct {
        output_scalar: []const u8 = "",
        output_json: ?std.json.Value = null,
        failure: ?[]const u8 = null,
        usage: Executor.Usage = .{},
        duration_ms: ?u64 = null,

        fn toPublic(rm: RawMock, arena: Allocator) Allocator.Error!NodeMock {
            const out = if (rm.output_json) |jv|
                try std.json.Stringify.valueAlloc(arena, jv, .{})
            else
                rm.output_scalar;
            return .{
                .output = out,
                .failure = rm.failure,
                .usage = rm.usage,
                .duration_ms = rm.duration_ms,
            };
        }
    };

    const RawNamedMock = struct {
        node: []const u8,
        mock: RawMock,
    };

    const RawDefaults = struct {
        line: usize = 1,
        inputs: std.json.ObjectMap = .empty,
        mocks: []const RawNamedMock = &.{},
        expect: ?Expectation = null,

        fn toPublic(rd: RawDefaults, arena: Allocator) Allocator.Error!SuiteDefaults {
            const pub_mocks = try arena.alloc(NamedMock, rd.mocks.len);
            for (rd.mocks, pub_mocks) |src, *dst| {
                dst.* = .{
                    .node = src.node,
                    .mock = try src.mock.toPublic(arena),
                };
            }
            return .{
                .inputs = rd.inputs,
                .mocks = pub_mocks,
                .expect = rd.expect,
            };
        }
    };

    const RawCase = struct {
        line: usize = 1,
        name: []const u8,
        description: []const u8 = "",
        matrix: CaseMatrix = &.{},
        inputs: std.json.ObjectMap = .empty,
        mocks: []const RawNamedMock = &.{},
        expect: ?Expectation = null,
    };

    const MatrixBinding = struct {
        key: []const u8,
        value: MatrixValue,
    };

    fn suiteDefaults(d: SuiteDecoder, source: *const yaml.Node) DecodeError!RawDefaults {
        if (source.data != .mapping) {
            return d.fail("line {d}: defaults must be a mapping", .{source.line});
        }
        var rd: RawDefaults = .{ .line = source.line };
        const Field = enum { inputs, mocks, expect };
        for (source.data.mapping) |entry| {
            switch (std.meta.stringToEnum(Field, entry.key) orelse
                return d.unknownField(entry, "defaults")) {
                .inputs => {
                    if (entry.node.value != .null) {
                        if (entry.node.data != .mapping or entry.node.value != .object) {
                            return d.fail("line {d}: defaults.inputs must be a mapping", .{entry.node.line});
                        }
                        rd.inputs = entry.node.value.object;
                    }
                },
                .mocks => {
                    if (entry.node.value != .null) {
                        rd.mocks = try d.rawNodeMocks(entry.node);
                    }
                },
                .expect => {
                    if (entry.node.value != .null) {
                        rd.expect = try d.expectation(entry.node);
                    }
                },
            }
        }
        return rd;
    }

    fn oneRawCase(d: SuiteDecoder, source: *const yaml.Node) DecodeError!RawCase {
        if (source.data != .mapping) {
            return d.fail("line {d}: case must be a mapping", .{source.line});
        }
        var rc: RawCase = .{ .line = source.line, .name = "" };
        var saw_name = false;

        const Field = enum { name, description, matrix, inputs, mocks, expect };
        for (source.data.mapping) |entry| {
            switch (std.meta.stringToEnum(Field, entry.key) orelse
                return d.unknownField(entry, "case")) {
                .name => {
                    rc.name = try d.nonEmptyString(entry.node, "case.name");
                    saw_name = true;
                },
                .description => {
                    rc.description = try d.string(entry.node, "case.description");
                },
                .matrix => {
                    if (entry.node.value != .null) {
                        rc.matrix = try d.caseMatrix(entry.node);
                    }
                },
                .inputs => {
                    if (entry.node.value != .null) {
                        if (entry.node.data != .mapping or entry.node.value != .object) {
                            return d.fail("line {d}: case.inputs must be a mapping", .{entry.node.line});
                        }
                        rc.inputs = entry.node.value.object;
                    }
                },
                .mocks => {
                    if (entry.node.value != .null) {
                        rc.mocks = try d.rawNodeMocks(entry.node);
                    }
                },
                .expect => {
                    if (entry.node.value != .null) {
                        rc.expect = try d.expectation(entry.node);
                    }
                },
            }
        }

        if (!saw_name or rc.name.len == 0) {
            return d.fail("line {d}: case requires a non-empty \"name\"", .{source.line});
        }
        return rc;
    }

    fn caseMatrix(d: SuiteDecoder, source: *const yaml.Node) DecodeError!CaseMatrix {
        if (source.data != .mapping or source.data.mapping.len == 0) {
            return d.fail("line {d}: case.matrix must be a non-empty mapping", .{source.line});
        }
        const entries = source.data.mapping;
        const axes = try d.arena.alloc(MatrixAxis, entries.len);
        var total_combos: usize = 1;

        for (entries, axes) |entry, *dst_axis| {
            const trimmed_key = std.mem.trim(u8, entry.key, &std.ascii.whitespace);
            if (trimmed_key.len == 0 or trimmed_key.len != entry.key.len or
                std.mem.indexOfAny(u8, entry.key, " \t\r\n{}") != null)
            {
                return d.fail(
                    "line {d}: matrix axis name \"{s}\" must be a non-empty identifier without whitespace or braces",
                    .{ entry.line, entry.key },
                );
            }
            if (entry.node.data != .sequence or entry.node.data.sequence.len == 0) {
                return d.fail(
                    "line {d}: matrix axis \"{s}\" must be a non-empty list",
                    .{ entry.node.line, entry.key },
                );
            }
            const items = entry.node.data.sequence;
            const vals = try d.arena.alloc(MatrixValue, items.len);
            for (items, vals) |item, *dst_val| {
                if (item.value == .null or item.data != .scalar) {
                    return d.fail(
                        "line {d}: matrix axis \"{s}\" values must be non-null scalars",
                        .{ item.line, entry.key },
                    );
                }
                dst_val.* = .{
                    .scalar = item.data.scalar,
                    .json = item.value,
                };
            }

            const next_combos = std.math.mul(usize, total_combos, vals.len) catch return d.fail(
                "line {d}: case.matrix exceeds maximum {d} combinations",
                .{ source.line, max_matrix_combinations },
            );
            if (next_combos > max_matrix_combinations) {
                return d.fail(
                    "line {d}: case.matrix expands to {d} combinations (maximum {d})",
                    .{ source.line, next_combos, max_matrix_combinations },
                );
            }
            total_combos = next_combos;
            dst_axis.* = .{ .key = entry.key, .values = vals };
        }
        return axes;
    }

    fn rawNodeMocks(d: SuiteDecoder, source: *const yaml.Node) DecodeError![]const RawNamedMock {
        if (source.data != .mapping) {
            return d.fail("line {d}: mocks must be a mapping", .{source.line});
        }
        const entries = source.data.mapping;
        const list = try d.arena.alloc(RawNamedMock, entries.len);
        for (entries, list) |entry, *dst| {
            if (std.mem.trim(u8, entry.key, &std.ascii.whitespace).len == 0) {
                return d.fail("line {d}: mock node ID must be non-empty", .{entry.line});
            }
            dst.* = .{
                .node = entry.key,
                .mock = try d.oneRawMock(entry.key, entry.node),
            };
        }
        return list;
    }

    fn oneRawMock(d: SuiteDecoder, node_id: []const u8, source: *const yaml.Node) DecodeError!RawMock {
        if (source.value == .null) {
            return d.fail("line {d}: mock for node \"{s}\" cannot be null", .{ source.line, node_id });
        }
        if (source.data == .scalar) {
            return .{ .output_scalar = source.data.scalar };
        }
        if (source.data != .mapping) {
            return d.fail("line {d}: mock for node \"{s}\" must be a mapping or scalar", .{ source.line, node_id });
        }

        var mock: RawMock = .{};
        var saw_output = false;
        var saw_failure = false;
        var saw_usage = false;
        var saw_duration = false;

        const Field = enum { output, failure, usage, duration_ms };
        for (source.data.mapping) |entry| {
            switch (std.meta.stringToEnum(Field, entry.key) orelse
                return d.unknownField(entry, "mock")) {
                .output => {
                    if (entry.node.value == .null and entry.node.data == .scalar) {
                        // Unquoted `output: null` vs quoted `output: "null"` / `output: ""`.
                        // Notice yaml.zig sets `.value = .{ .string = text }` for quoted scalars!
                        return d.fail("line {d}: mock \"{s}\" output cannot be null", .{ entry.line, node_id });
                    }
                    saw_output = true;
                    if (entry.node.data == .scalar) {
                        mock.output_scalar = entry.node.data.scalar;
                    } else {
                        mock.output_json = entry.node.value;
                    }
                },
                .failure => {
                    if (entry.node.value != .null) {
                        saw_failure = true;
                        mock.failure = try d.nonEmptyString(entry.node, "mock.failure");
                    }
                },
                .usage => {
                    if (entry.node.value != .null) {
                        saw_usage = true;
                        mock.usage = try d.mockUsage(entry.node);
                    }
                },
                .duration_ms => {
                    if (entry.node.value != .null) {
                        saw_duration = true;
                        mock.duration_ms = try d.nonNegativeU64(entry.node, "mock.duration_ms");
                    }
                },
            }
        }

        if (saw_output and saw_failure) {
            return d.fail("line {d}: mock \"{s}\" cannot specify both \"output\" and \"failure\"", .{ source.line, node_id });
        }
        if (!saw_output and !saw_failure and !saw_usage and !saw_duration) {
            return d.fail("line {d}: mock \"{s}\" must specify \"output\", \"failure\", \"usage\", or \"duration_ms\"", .{ source.line, node_id });
        }
        return mock;
    }

    fn mockUsage(d: SuiteDecoder, source: *const yaml.Node) DecodeError!Executor.Usage {
        if (source.data != .mapping) {
            return d.fail("line {d}: mock.usage must be a mapping", .{source.line});
        }
        var u: Executor.Usage = .{};
        const Field = enum { model, input_tokens, output_tokens };
        for (source.data.mapping) |entry| {
            switch (std.meta.stringToEnum(Field, entry.key) orelse
                return d.unknownField(entry, "mock.usage")) {
                .model => u.model = try d.nonEmptyString(entry.node, "mock.usage.model"),
                .input_tokens => u.input_tokens = try d.nonNegativeU64(entry.node, "mock.usage.input_tokens"),
                .output_tokens => u.output_tokens = try d.nonNegativeU64(entry.node, "mock.usage.output_tokens"),
            }
        }
        return u;
    }

    fn expectation(d: SuiteDecoder, source: *const yaml.Node) DecodeError!Expectation {
        if (source.data != .mapping) {
            return d.fail("line {d}: expect must be a mapping", .{source.line});
        }
        if (source.data.mapping.len == 0) {
            return d.fail("line {d}: expect must specify at least one assertion", .{source.line});
        }

        var exp: Expectation = .{};
        const Field = enum {
            succeeded,
            budget_exceeded,
            max_total_tokens,
            max_duration_ms,
            fallbacks_used,
            node_status,
            node_fallback,
            outputs,
        };
        for (source.data.mapping) |entry| {
            switch (std.meta.stringToEnum(Field, entry.key) orelse
                return d.unknownField(entry, "expect")) {
                .succeeded => {
                    if (entry.node.value != .bool) {
                        return d.fail("line {d}: expect.succeeded must be a boolean", .{entry.node.line});
                    }
                    exp.succeeded = entry.node.value.bool;
                },
                .budget_exceeded => {
                    exp.budget_exceeded = switch (entry.node.value) {
                        .bool => |b| .{ .flag = b },
                        .string => |s| blk: {
                            if (std.mem.trim(u8, s, &std.ascii.whitespace).len == 0) {
                                return d.fail("line {d}: expect.budget_exceeded must be a boolean or non-empty string", .{entry.node.line});
                            }
                            break :blk .{ .contains = s };
                        },
                        else => return d.fail("line {d}: expect.budget_exceeded must be a boolean or non-empty string", .{entry.node.line}),
                    };
                },
                .max_total_tokens => {
                    exp.max_total_tokens = try d.nonNegativeU64(entry.node, "expect.max_total_tokens");
                },
                .max_duration_ms => {
                    exp.max_duration_ms = try d.nonNegativeU64(entry.node, "expect.max_duration_ms");
                },
                .fallbacks_used => {
                    const v = try d.nonNegativeU64(entry.node, "expect.fallbacks_used");
                    exp.fallbacks_used = std.math.cast(usize, v) orelse
                        return d.fail("line {d}: expect.fallbacks_used out of range", .{entry.node.line});
                },
                .node_status => {
                    exp.node_status = try d.nodeStatusAssertions(entry.node);
                },
                .node_fallback => {
                    exp.node_fallback = try d.nodeFallbackAssertions(entry.node);
                },
                .outputs => {
                    exp.outputs = try d.outputAssertions(entry.node);
                },
            }
        }
        return exp;
    }

    fn nodeStatusAssertions(d: SuiteDecoder, source: *const yaml.Node) DecodeError![]const NodeStatusAssertion {
        if (source.data != .mapping or source.data.mapping.len == 0) {
            return d.fail("line {d}: expect.node_status must be a non-empty mapping", .{source.line});
        }
        const entries = source.data.mapping;
        const out = try d.arena.alloc(NodeStatusAssertion, entries.len);
        for (entries, out) |entry, *dst| {
            if (std.mem.trim(u8, entry.key, &std.ascii.whitespace).len == 0) {
                return d.fail("line {d}: expect.node_status node ID must be non-empty", .{entry.line});
            }
            const status_str = try d.nonEmptyString(entry.node, "expect.node_status");
            const status = std.meta.stringToEnum(Scheduler.Status, status_str) orelse return d.fail(
                "line {d}: expect.node_status for \"{s}\" must be \"succeeded\", \"failed\", or \"skipped\"",
                .{ entry.node.line, entry.key },
            );
            dst.* = .{ .node = entry.key, .status = status };
        }
        return out;
    }

    fn nodeFallbackAssertions(d: SuiteDecoder, source: *const yaml.Node) DecodeError![]const NodeFallbackAssertion {
        if (source.data != .mapping or source.data.mapping.len == 0) {
            return d.fail("line {d}: expect.node_fallback must be a non-empty mapping", .{source.line});
        }
        const entries = source.data.mapping;
        const out = try d.arena.alloc(NodeFallbackAssertion, entries.len);
        for (entries, out) |entry, *dst| {
            if (std.mem.trim(u8, entry.key, &std.ascii.whitespace).len == 0) {
                return d.fail("line {d}: expect.node_fallback node ID must be non-empty", .{entry.line});
            }
            if (entry.node.value != .bool) {
                return d.fail(
                    "line {d}: expect.node_fallback for \"{s}\" must be a boolean",
                    .{ entry.node.line, entry.key },
                );
            }
            dst.* = .{ .node = entry.key, .fallback_used = entry.node.value.bool };
        }
        return out;
    }

    fn expandRawCase(
        d: SuiteDecoder,
        defaults: RawDefaults,
        rc: RawCase,
        expanded: *std.ArrayList(Case),
    ) DecodeError!void {
        if (rc.matrix.len == 0) {
            const c = try d.buildExpandedCase(defaults, rc, &.{});
            try d.appendUniqueCase(rc.line, expanded, c);
            return;
        }

        const dims = rc.matrix.len;
        const indices = try d.arena.alloc(usize, dims);
        @memset(indices, 0);
        const bindings = try d.arena.alloc(MatrixBinding, dims);

        while (true) {
            for (rc.matrix, indices, bindings) |axis, idx, *b| {
                b.* = .{
                    .key = axis.key,
                    .value = axis.values[idx],
                };
            }

            const c = try d.buildExpandedCase(defaults, rc, bindings);
            try d.appendUniqueCase(rc.line, expanded, c);

            var pos: usize = dims;
            while (pos > 0) {
                pos -= 1;
                indices[pos] += 1;
                if (indices[pos] < rc.matrix[pos].values.len) break;
                indices[pos] = 0;
            } else {
                break;
            }
        }
    }

    fn appendUniqueCase(
        d: SuiteDecoder,
        line: usize,
        expanded: *std.ArrayList(Case),
        c: Case,
    ) DecodeError!void {
        for (expanded.items) |prev| {
            if (std.mem.eql(u8, prev.name, c.name)) {
                return d.fail("line {d}: duplicate case name \"{s}\"", .{ line, c.name });
            }
        }
        try expanded.append(d.arena, c);
    }

    fn buildExpandedCase(
        d: SuiteDecoder,
        defaults: RawDefaults,
        rc: RawCase,
        bindings: []const MatrixBinding,
    ) DecodeError!Case {
        var name_used_placeholder = false;
        const sub_name = try d.substituteMatrixString(
            rc.line,
            rc.name,
            rc.name,
            bindings,
            &name_used_placeholder,
        );
        const final_name = if (bindings.len > 0 and !name_used_placeholder) blk: {
            var buf: std.ArrayList(u8) = .empty;
            try buf.appendSlice(d.arena, rc.name);
            try buf.appendSlice(d.arena, " [");
            for (bindings, 0..) |b, idx| {
                if (idx > 0) try buf.appendSlice(d.arena, ", ");
                try buf.print(d.arena, "{s}={s}", .{ b.key, b.value.scalar });
            }
            try buf.append(d.arena, ']');
            break :blk buf.items;
        } else sub_name;

        if (std.mem.trim(u8, final_name, &std.ascii.whitespace).len == 0) {
            return d.fail("line {d}: expanded case.name must be non-empty", .{rc.line});
        }

        const final_desc = try d.substituteMatrixString(
            rc.line,
            rc.name,
            rc.description,
            bindings,
            null,
        );

        // Merge defaults.inputs beneath rc.inputs, then substitute matrix placeholders.
        var merged_inputs: std.json.ObjectMap = .empty;
        for (defaults.inputs.keys()) |k| {
            const sub_v = try d.substituteMatrixJsonValue(rc.line, rc.name, defaults.inputs.get(k).?, bindings);
            try merged_inputs.put(d.arena, k, sub_v);
        }
        for (rc.inputs.keys()) |k| {
            const sub_v = try d.substituteMatrixJsonValue(rc.line, rc.name, rc.inputs.get(k).?, bindings);
            try merged_inputs.put(d.arena, k, sub_v);
        }

        // Merge defaults.mocks beneath rc.mocks by node ID, then substitute & materialize.
        var merged_raw_mocks: std.ArrayList(RawNamedMock) = .empty;
        for (defaults.mocks) |dm| {
            try merged_raw_mocks.append(d.arena, dm);
        }
        for (rc.mocks) |cm| {
            var replaced = false;
            for (merged_raw_mocks.items) |*existing| {
                if (std.mem.eql(u8, existing.node, cm.node)) {
                    existing.* = cm;
                    replaced = true;
                    break;
                }
            }
            if (!replaced) {
                try merged_raw_mocks.append(d.arena, cm);
            }
        }
        const final_mocks = try d.arena.alloc(NamedMock, merged_raw_mocks.items.len);
        for (merged_raw_mocks.items, final_mocks) |rm, *dst| {
            dst.* = .{
                .node = rm.node,
                .mock = try d.materializeRawMock(rc.line, rc.name, rm.mock, bindings),
            };
        }

        const merged_expect = try d.mergeAndSubstituteExpect(rc.line, rc.name, defaults.expect, rc.expect, bindings);

        return .{
            .name = final_name,
            .description = final_desc,
            .inputs = merged_inputs,
            .mocks = final_mocks,
            .expect = merged_expect,
        };
    }

    fn materializeRawMock(
        d: SuiteDecoder,
        line: usize,
        case_name: []const u8,
        rm: RawMock,
        bindings: []const MatrixBinding,
    ) DecodeError!NodeMock {
        const out = if (rm.output_json) |jv| blk: {
            const sub_jv = try d.substituteMatrixJsonValue(line, case_name, jv, bindings);
            break :blk try std.json.Stringify.valueAlloc(d.arena, sub_jv, .{});
        } else try d.substituteMatrixString(line, case_name, rm.output_scalar, bindings, null);

        const failure = if (rm.failure) |f|
            try d.substituteMatrixString(line, case_name, f, bindings, null)
        else
            null;

        const model = if (rm.usage.model.len > 0)
            try d.substituteMatrixString(line, case_name, rm.usage.model, bindings, null)
        else
            "";

        return .{
            .output = out,
            .failure = failure,
            .usage = .{
                .model = model,
                .input_tokens = rm.usage.input_tokens,
                .output_tokens = rm.usage.output_tokens,
            },
            .duration_ms = rm.duration_ms,
        };
    }

    fn mergeAndSubstituteExpect(
        d: SuiteDecoder,
        line: usize,
        case_name: []const u8,
        def_opt: ?Expectation,
        case_opt: ?Expectation,
        bindings: []const MatrixBinding,
    ) DecodeError!Expectation {
        if (def_opt == null and case_opt == null) {
            return .{ .succeeded = true };
        }

        const def_exp: Expectation = def_opt orelse .{};
        const case_exp: Expectation = case_opt orelse .{};

        var merged: Expectation = .{
            .succeeded = case_exp.succeeded orelse def_exp.succeeded,
            .budget_exceeded = case_exp.budget_exceeded orelse def_exp.budget_exceeded,
            .max_total_tokens = case_exp.max_total_tokens orelse def_exp.max_total_tokens,
            .max_duration_ms = case_exp.max_duration_ms orelse def_exp.max_duration_ms,
            .fallbacks_used = case_exp.fallbacks_used orelse def_exp.fallbacks_used,
        };

        // Merge node_status by node ID (case overrides defaults).
        var status_list: std.ArrayList(NodeStatusAssertion) = .empty;
        for (def_exp.node_status) |ns| {
            try status_list.append(d.arena, ns);
        }
        for (case_exp.node_status) |ns| {
            var replaced = false;
            for (status_list.items) |*existing| {
                if (std.mem.eql(u8, existing.node, ns.node)) {
                    existing.* = ns;
                    replaced = true;
                    break;
                }
            }
            if (!replaced) try status_list.append(d.arena, ns);
        }
        merged.node_status = status_list.items;

        // Merge node_fallback by node ID (case overrides defaults).
        var fb_list: std.ArrayList(NodeFallbackAssertion) = .empty;
        for (def_exp.node_fallback) |nf| {
            try fb_list.append(d.arena, nf);
        }
        for (case_exp.node_fallback) |nf| {
            var replaced = false;
            for (fb_list.items) |*existing| {
                if (std.mem.eql(u8, existing.node, nf.node)) {
                    existing.* = nf;
                    replaced = true;
                    break;
                }
            }
            if (!replaced) try fb_list.append(d.arena, nf);
        }
        merged.node_fallback = fb_list.items;

        // Merge outputs by output name: case assertions for output X replace defaults assertions for output X.
        var out_list: std.ArrayList(OutputAssertion) = .empty;
        for (def_exp.outputs) |oa| {
            var overridden = false;
            for (case_exp.outputs) |coa| {
                if (std.mem.eql(u8, coa.output, oa.output)) {
                    overridden = true;
                    break;
                }
            }
            if (!overridden) {
                try out_list.append(d.arena, try d.substituteOutputAssertion(line, case_name, oa, bindings));
            }
        }
        for (case_exp.outputs) |coa| {
            try out_list.append(d.arena, try d.substituteOutputAssertion(line, case_name, coa, bindings));
        }
        merged.outputs = out_list.items;

        if (merged.budget_exceeded) |be| {
            switch (be) {
                .flag => {},
                .contains => |s| {
                    merged.budget_exceeded = .{
                        .contains = try d.substituteMatrixString(line, case_name, s, bindings, null),
                    };
                },
            }
        }

        // When a case omits `expect:` and `defaults.expect` did not explicitly set `succeeded`
        // (nor expect a budget trip), keep the standard default `succeeded = true`.
        if (case_opt == null and merged.succeeded == null) {
            const expects_budget_trip = if (merged.budget_exceeded) |be| switch (be) {
                .flag => |b| b,
                .contains => true,
            } else false;
            if (!expects_budget_trip) {
                merged.succeeded = true;
            }
        }

        return merged;
    }

    fn substituteOutputAssertion(
        d: SuiteDecoder,
        line: usize,
        case_name: []const u8,
        oa: OutputAssertion,
        bindings: []const MatrixBinding,
    ) DecodeError!OutputAssertion {
        const ptr: ?[]const u8 = if (oa.pointer) |p| blk: {
            var used = false;
            const sub_p = try d.substituteMatrixString(line, case_name, p, bindings, &used);
            if (used and !workflow.validateJsonPointer(sub_p)) {
                return d.fail(
                    "line {d}: expect.outputs \"{s}\" pointer must be a valid RFC 6901 JSON pointer",
                    .{ line, oa.output },
                );
            }
            break :blk sub_p;
        } else null;

        const sub_op: workflow.WhenOp = switch (oa.op) {
            .equals => |s| .{ .equals = try d.substituteMatrixString(line, case_name, s, bindings, null) },
            .not_equals => |s| .{ .not_equals = try d.substituteMatrixString(line, case_name, s, bindings, null) },
            .contains => |s| .{ .contains = try d.substituteMatrixString(line, case_name, s, bindings, null) },
            .starts_with => |s| .{ .starts_with = try d.substituteMatrixString(line, case_name, s, bindings, null) },
            .ends_with => |s| .{ .ends_with = try d.substituteMatrixString(line, case_name, s, bindings, null) },
            .in => |items| blk: {
                const sub_items = try d.arena.alloc([]const u8, items.len);
                for (items, sub_items) |it, *dst| {
                    dst.* = try d.substituteMatrixString(line, case_name, it, bindings, null);
                }
                break :blk .{ .in = sub_items };
            },
            .is_empty, .exists, .gt, .gte, .lt, .lte => oa.op,
        };

        return .{
            .output = oa.output,
            .pointer = ptr,
            .op = sub_op,
        };
    }

    fn substituteMatrixObjectMap(
        d: SuiteDecoder,
        line: usize,
        case_name: []const u8,
        obj: std.json.ObjectMap,
        bindings: []const MatrixBinding,
    ) DecodeError!std.json.ObjectMap {
        var out: std.json.ObjectMap = .empty;
        for (obj.keys()) |k| {
            const sub_k = try d.substituteMatrixString(line, case_name, k, bindings, null);
            const sub_v = try d.substituteMatrixJsonValue(line, case_name, obj.get(k).?, bindings);
            try out.put(d.arena, sub_k, sub_v);
        }
        return out;
    }

    fn substituteMatrixJsonValue(
        d: SuiteDecoder,
        line: usize,
        case_name: []const u8,
        val: std.json.Value,
        bindings: []const MatrixBinding,
    ) DecodeError!std.json.Value {
        return switch (val) {
            .null, .bool, .integer, .float, .number_string => val,
            .string => |s| blk: {
                if (s.len >= 4 and std.mem.startsWith(u8, s, "{{") and std.mem.endsWith(u8, s, "}}")) {
                    if (std.mem.indexOfPos(u8, s, 2, "}}")) |close| {
                        if (close == s.len - 2) {
                            const expr = std.mem.trim(u8, s[2..close], &std.ascii.whitespace);
                            if (std.mem.eql(u8, expr, "matrix") or std.mem.eql(u8, expr, "matrix.")) {
                                return d.fail(
                                    "line {d}: case \"{s}\" has invalid matrix placeholder \"{{{{{s}}}}}\"",
                                    .{ line, case_name, expr },
                                );
                            }
                            if (std.mem.startsWith(u8, expr, "matrix.")) {
                                const axis = std.mem.trim(u8, expr["matrix.".len..], &std.ascii.whitespace);
                                if (axis.len == 0) {
                                    return d.fail(
                                        "line {d}: case \"{s}\" has empty matrix axis in placeholder",
                                        .{ line, case_name },
                                    );
                                }
                                const mv = findBinding(bindings, axis) orelse {
                                    if (bindings.len == 0) {
                                        return d.fail(
                                            "line {d}: case \"{s}\" references \"{{{{matrix.{s}}}}}\" without a matrix",
                                            .{ line, case_name, axis },
                                        );
                                    }
                                    return d.fail(
                                        "line {d}: case \"{s}\" references unknown matrix axis \"{s}\"",
                                        .{ line, case_name, axis },
                                    );
                                };
                                break :blk mv.json;
                            }
                        }
                    }
                }
                break :blk .{ .string = try d.substituteMatrixString(line, case_name, s, bindings, null) };
            },
            .array => |arr| blk: {
                var new_arr: std.json.Array = .init(d.arena);
                try new_arr.ensureTotalCapacity(arr.items.len);
                for (arr.items) |item| {
                    new_arr.appendAssumeCapacity(try d.substituteMatrixJsonValue(line, case_name, item, bindings));
                }
                break :blk .{ .array = new_arr };
            },
            .object => |obj| .{ .object = try d.substituteMatrixObjectMap(line, case_name, obj, bindings) },
        };
    }

    fn substituteMatrixString(
        d: SuiteDecoder,
        line: usize,
        case_name: []const u8,
        src: []const u8,
        bindings: []const MatrixBinding,
        saw_matrix_placeholder: ?*bool,
    ) DecodeError![]const u8 {
        if (std.mem.indexOf(u8, src, "{{") == null) return src;

        var out: std.ArrayList(u8) = .empty;
        var i: usize = 0;
        while (i < src.len) {
            if (i + 1 < src.len and src[i] == '{' and src[i + 1] == '{') {
                if (std.mem.indexOfPos(u8, src, i + 2, "}}")) |close| {
                    const expr = std.mem.trim(u8, src[i + 2 .. close], &std.ascii.whitespace);
                    if (std.mem.eql(u8, expr, "matrix") or std.mem.eql(u8, expr, "matrix.")) {
                        return d.fail(
                            "line {d}: case \"{s}\" has invalid matrix placeholder \"{{{{{s}}}}}\"",
                            .{ line, case_name, expr },
                        );
                    }
                    if (std.mem.startsWith(u8, expr, "matrix.")) {
                        const axis = std.mem.trim(u8, expr["matrix.".len..], &std.ascii.whitespace);
                        if (axis.len == 0) {
                            return d.fail(
                                "line {d}: case \"{s}\" has empty matrix axis in placeholder",
                                .{ line, case_name },
                            );
                        }
                        const mv = findBinding(bindings, axis) orelse {
                            if (bindings.len == 0) {
                                return d.fail(
                                    "line {d}: case \"{s}\" references \"{{{{matrix.{s}}}}}\" without a matrix",
                                    .{ line, case_name, axis },
                                );
                            }
                            return d.fail(
                                "line {d}: case \"{s}\" references unknown matrix axis \"{s}\"",
                                .{ line, case_name, axis },
                            );
                        };
                        if (saw_matrix_placeholder) |flag| flag.* = true;
                        try out.appendSlice(d.arena, mv.scalar);
                        i = close + 2;
                        continue;
                    }
                    try out.appendSlice(d.arena, src[i .. close + 2]);
                    i = close + 2;
                    continue;
                } else {
                    const rest = std.mem.trimStart(u8, src[i + 2 ..], &std.ascii.whitespace);
                    if (std.mem.startsWith(u8, rest, "matrix")) {
                        return d.fail(
                            "line {d}: case \"{s}\" has unclosed \"{{{{matrix...\" placeholder",
                            .{ line, case_name },
                        );
                    }
                }
            }
            try out.append(d.arena, src[i]);
            i += 1;
        }
        return out.items;
    }

    fn findBinding(bindings: []const MatrixBinding, key: []const u8) ?MatrixValue {
        for (bindings) |b| {
            if (std.mem.eql(u8, b.key, key)) return b.value;
        }
        return null;
    }

    fn outputAssertions(d: SuiteDecoder, source: *const yaml.Node) DecodeError![]const OutputAssertion {
        if (source.data != .mapping or source.data.mapping.len == 0) {
            return d.fail("line {d}: expect.outputs must be a non-empty mapping", .{source.line});
        }
        var list: std.ArrayList(OutputAssertion) = .empty;
        for (source.data.mapping) |entry| {
            if (std.mem.trim(u8, entry.key, &std.ascii.whitespace).len == 0) {
                return d.fail("line {d}: expect.outputs name must be non-empty", .{entry.line});
            }
            if (entry.node.value == .null) {
                return d.fail("line {d}: expect.outputs \"{s}\" cannot be null", .{ entry.line, entry.key });
            }
            switch (entry.node.data) {
                .scalar => |s| {
                    try list.append(d.arena, .{
                        .output = entry.key,
                        .pointer = null,
                        .op = .{ .equals = s },
                    });
                },
                .mapping => {
                    try list.append(d.arena, try d.oneOutputPredicate(entry.key, entry.node));
                },
                .sequence => |items| {
                    if (items.len == 0) {
                        return d.fail("line {d}: expect.outputs \"{s}\" predicate list must be non-empty", .{ entry.line, entry.key });
                    }
                    for (items) |item| {
                        try list.append(d.arena, try d.oneOutputPredicate(entry.key, item));
                    }
                },
            }
        }
        return list.items;
    }

    fn oneOutputPredicate(d: SuiteDecoder, output_name: []const u8, source: *const yaml.Node) DecodeError!OutputAssertion {
        if (source.data != .mapping) {
            return d.fail("line {d}: output assertion for \"{s}\" must be a mapping", .{ source.line, output_name });
        }
        const Field = enum { pointer, equals, not_equals, contains, starts_with, ends_with, is_empty, in, exists, gt, gte, lt, lte };
        var pointer: ?[]const u8 = null;
        var op: ?workflow.WhenOp = null;
        var op_count: usize = 0;

        for (source.data.mapping) |entry| {
            switch (std.meta.stringToEnum(Field, entry.key) orelse
                return d.unknownField(entry, "expect.outputs")) {
                .pointer => {
                    if (entry.node.value != .null) {
                        const p = try d.string(entry.node, "expect.outputs.pointer");
                        if (!workflow.validateJsonPointer(p)) {
                            return d.fail(
                                "line {d}: expect.outputs \"{s}\" pointer must be a valid RFC 6901 JSON pointer",
                                .{ entry.line, output_name },
                            );
                        }
                        pointer = p;
                    }
                },
                .equals => {
                    op = .{ .equals = try d.nonNullScalar(entry.node, "expect.outputs.equals") };
                    op_count += 1;
                },
                .not_equals => {
                    op = .{ .not_equals = try d.nonNullScalar(entry.node, "expect.outputs.not_equals") };
                    op_count += 1;
                },
                .contains => {
                    op = .{ .contains = try d.nonNullScalar(entry.node, "expect.outputs.contains") };
                    op_count += 1;
                },
                .starts_with => {
                    op = .{ .starts_with = try d.nonNullScalar(entry.node, "expect.outputs.starts_with") };
                    op_count += 1;
                },
                .ends_with => {
                    op = .{ .ends_with = try d.nonNullScalar(entry.node, "expect.outputs.ends_with") };
                    op_count += 1;
                },
                .is_empty => {
                    if (entry.node.value != .bool) {
                        return d.fail("line {d}: expect.outputs.is_empty must be a boolean", .{entry.line});
                    }
                    op = .{ .is_empty = entry.node.value.bool };
                    op_count += 1;
                },
                .in => {
                    if (entry.node.data != .sequence or entry.node.data.sequence.len == 0) {
                        return d.fail("line {d}: expect.outputs.in must be a non-empty list of scalars", .{entry.line});
                    }
                    const items = try d.arena.alloc([]const u8, entry.node.data.sequence.len);
                    for (entry.node.data.sequence, items) |it, *dst| {
                        dst.* = try d.nonNullScalar(it, "expect.outputs.in");
                    }
                    op = .{ .in = items };
                    op_count += 1;
                },
                .exists => {
                    if (entry.node.value != .bool) {
                        return d.fail("line {d}: expect.outputs.exists must be a boolean", .{entry.line});
                    }
                    op = .{ .exists = entry.node.value.bool };
                    op_count += 1;
                },
                .gt => {
                    op = .{ .gt = try d.finiteFloat(entry.node, "expect.outputs.gt") };
                    op_count += 1;
                },
                .gte => {
                    op = .{ .gte = try d.finiteFloat(entry.node, "expect.outputs.gte") };
                    op_count += 1;
                },
                .lt => {
                    op = .{ .lt = try d.finiteFloat(entry.node, "expect.outputs.lt") };
                    op_count += 1;
                },
                .lte => {
                    op = .{ .lte = try d.finiteFloat(entry.node, "expect.outputs.lte") };
                    op_count += 1;
                },
            }
        }

        if (op_count == 0) {
            return d.fail(
                "line {d}: output assertion for \"{s}\" requires an operator (equals, not_equals, contains, starts_with, ends_with, is_empty, in, exists, gt, gte, lt, or lte)",
                .{ source.line, output_name },
            );
        }
        if (op_count > 1) {
            return d.fail("line {d}: output assertion for \"{s}\" must specify only one operator", .{ source.line, output_name });
        }

        return .{
            .output = output_name,
            .pointer = pointer,
            .op = op.?,
        };
    }
};

// ============================================================================
// Unit Tests
// ============================================================================

const testing = std.testing;
const Logger = @import("Logger.zig");
const http_transport = @import("http_transport.zig");

const test_executors: std.StaticStringMap(Executor) = .initComptime(.{
    .{ "shell", @import("executor/shell.zig").executor },
    .{ "template", template_exec.executor },
    .{ "json", json_exec.executor },
    .{ "guard", guard_exec.executor },
    .{ "coalesce", coalesce_exec.executor },
    .{ "rank", rank_exec.executor },
    .{ "switch", switch_exec.executor },
    .{ "chunk", chunk_exec.executor },
    .{ "aggregate", aggregate_exec.executor },
    .{ "extract", extract_exec.executor },
    .{ "map", map_exec.executor },
    .{ "http", http_exec.executor },
    .{ "embed", embed_exec.executor },
    .{ "llm", llm_exec.executor },
});

test "parseSuite decodes valid suite and rejects unknown fields, duplicates, and empty cases" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: []const u8 = "";

    const valid_src =
        \\name: rag-regression
        \\workflow: ./rag.yaml
        \\share_cache: true
        \\cases:
        \\  - name: high-score
        \\    inputs:
        \\      query: "token budget"
        \\    mocks:
        \\      ask_llm:
        \\        output:
        \\          answer: "Budgets halt unstarted nodes."
        \\          confidence: 0.92
        \\        usage:
        \\          model: gpt-4o-mini
        \\          input_tokens: 110
        \\          output_tokens: 25
        \\    expect:
        \\      succeeded: true
        \\      budget_exceeded: false
        \\      max_total_tokens: 200
        \\      node_status:
        \\        ask_llm: succeeded
        \\      outputs:
        \\        result:
        \\          - pointer: /answer
        \\            contains: "Budgets"
        \\          - pointer: /confidence
        \\            gte: 0.8
    ;
    const suite = try parseSuite(a, valid_src, &diag);
    try testing.expectEqualStrings("rag-regression", suite.name);
    try testing.expectEqualStrings("./rag.yaml", suite.workflow.?);
    try testing.expect(suite.share_cache);
    try testing.expectEqual(@as(usize, 1), suite.cases.len);
    try testing.expectEqualStrings("high-score", suite.cases[0].name);
    try testing.expectEqual(@as(usize, 1), suite.cases[0].mocks.len);
    try testing.expectEqual(@as(u64, 110), suite.cases[0].mocks[0].mock.usage.input_tokens.?);
    try testing.expectEqual(@as(usize, 2), suite.cases[0].expect.outputs.len);

    // Unknown top-level field
    try testing.expectError(error.InvalidSuite, parseSuite(a,
        \\name: s
        \\bogus: true
        \\cases:
        \\  - name: c1
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "unknown field \"bogus\"") != null);

    // Duplicate case name
    try testing.expectError(error.InvalidSuite, parseSuite(a,
        \\cases:
        \\  - name: dup
        \\  - name: dup
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "duplicate case name \"dup\"") != null);

    // Empty cases
    try testing.expectError(error.InvalidSuite, parseSuite(a,
        \\name: empty
        \\cases: []
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "non-empty list") != null);

    // Both output and failure on mock
    try testing.expectError(error.InvalidSuite, parseSuite(a,
        \\cases:
        \\  - name: bad-mock
        \\    mocks:
        \\      n1:
        \\        output: "ok"
        \\        failure: "boom"
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "cannot specify both") != null);

    // Invalid RFC 6901 pointer on expect.outputs
    try testing.expectError(error.InvalidSuite, parseSuite(a,
        \\cases:
        \\  - name: bad-ptr
        \\    expect:
        \\      outputs:
        \\        ans:
        \\          pointer: missing_slash
        \\          equals: "x"
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "RFC 6901") != null);
}

test "validateSuiteAgainstWorkflow rejects invalid inputs, unknown mock nodes, status nodes, and outputs upfront" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: []const u8 = "";

    const wf = try workflow.parse(a,
        \\name: sample
        \\inputs:
        \\  threshold:
        \\    type: number
        \\    required: true
        \\outputs:
        \\  final:
        \\    node: step1
        \\nodes:
        \\  - id: step1
        \\    type: template
        \\    with:
        \\      template: "{{inputs.threshold}}"
    , &diag);

    // Wrong input type
    const s_bad_inp = try parseSuite(a,
        \\cases:
        \\  - name: wrong-type
        \\    inputs:
        \\      threshold: "not-a-number"
    , &diag);
    try testing.expectError(error.InvalidSuite, validateSuiteAgainstWorkflow(a, s_bad_inp, wf, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "case \"wrong-type\"") != null);

    // Unknown mock node
    const s_bad_mock = try parseSuite(a,
        \\cases:
        \\  - name: ghost-mock
        \\    inputs:
        \\      threshold: 0.5
        \\    mocks:
        \\      ghost: "hi"
    , &diag);
    try testing.expectError(error.InvalidSuite, validateSuiteAgainstWorkflow(a, s_bad_mock, wf, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "unknown node \"ghost\"") != null);

    // Unknown node_status node
    const s_bad_status = try parseSuite(a,
        \\cases:
        \\  - name: ghost-status
        \\    inputs:
        \\      threshold: 0.5
        \\    expect:
        \\      node_status:
        \\        ghost: succeeded
    , &diag);
    try testing.expectError(error.InvalidSuite, validateSuiteAgainstWorkflow(a, s_bad_status, wf, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "expect.node_status references unknown node \"ghost\"") != null);

    // Undeclared workflow output
    const s_bad_out = try parseSuite(a,
        \\cases:
        \\  - name: ghost-out
        \\    inputs:
        \\      threshold: 0.5
        \\    expect:
        \\      outputs:
        \\        undeclared_out: "x"
    , &diag);
    try testing.expectError(error.InvalidSuite, validateSuiteAgainstWorkflow(a, s_bad_out, wf, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "undeclared workflow output \"undeclared_out\"") != null);
}

test "runNative and runPortable execute mocked LLM + portable pipeline with share_cache, budget, retries, and parity" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: []const u8 = "";

    const wf_yaml =
        \\name: eval-pipeline
        \\budget:
        \\  max_total_tokens: 500
        \\inputs:
        \\  query:
        \\    type: string
        \\outputs:
        \\  answer:
        \\    node: synth
        \\    pointer: /answer
        \\    default: "fallback-answer"
        \\  confidence:
        \\    node: synth
        \\    pointer: /confidence
        \\    default: "0"
        \\nodes:
        \\  - id: split
        \\    type: chunk
        \\    with:
        \\      text: "# Intro\nDagobert enforces token budgets deterministically.\n\n# Eval\nOffline eval suites mock LLM calls."
        \\      strategy: markdown
        \\      max_chars: 120
        \\  - id: retrieve
        \\    type: rank
        \\    depends_on: [split]
        \\    with:
        \\      metric: bm25
        \\      query: "{{inputs.query}}"
        \\      candidates_from: split
        \\      top_k: 1
        \\  - id: synth
        \\    type: llm
        \\    cache: true
        \\    depends_on: [retrieve]
        \\    when:
        \\      node: retrieve
        \\      pointer: /0/score
        \\      gt: 0.0
        \\    retry:
        \\      max_attempts: 2
        \\      backoff_ms: 0
        \\    with:
        \\      provider: openai
        \\      model: gpt-4o-mini
        \\      prompt: "Context: {{retrieve}}\nQuestion: {{inputs.query}}"
        \\  - id: check
        \\    type: guard
        \\    depends_on: [synth]
        \\    when:
        \\      node: synth
        \\      pointer: /confidence
        \\      gte: 0.5
        \\    with:
        \\      from: synth
        \\      schema:
        \\        type: object
        \\        required: [answer, confidence]
        \\        properties:
        \\          answer:
        \\            type: string
        \\            minLength: 3
        \\          confidence:
        \\            type: number
        \\            minimum: 0.5
    ;

    const suite_yaml =
        \\name: pipeline-suite
        \\share_cache: true
        \\cases:
        \\  - name: high-confidence-miss
        \\    inputs:
        \\      query: "token budgets"
        \\    mocks:
        \\      synth:
        \\        output:
        \\          answer: "Token budgets halt new dispatches."
        \\          confidence: 0.91
        \\        usage:
        \\          model: gpt-4o-mini
        \\          input_tokens: 100
        \\          output_tokens: 30
        \\    expect:
        \\      succeeded: true
        \\      budget_exceeded: false
        \\      max_total_tokens: 150
        \\      node_status:
        \\        synth: succeeded
        \\        check: succeeded
        \\      outputs:
        \\        answer:
        \\          contains: "Token budgets"
        \\        confidence:
        \\          gte: 0.9
        \\  - name: high-confidence-cache-hit
        \\    inputs:
        \\      query: "token budgets"
        \\    mocks:
        \\      synth:
        \\        failure: "should not execute when cached"
        \\    expect:
        \\      succeeded: true
        \\      max_total_tokens: 0
        \\      node_status:
        \\        synth: succeeded
        \\        check: succeeded
        \\      outputs:
        \\        answer: "Token budgets halt new dispatches."
        \\  - name: no-match-fallback
        \\    inputs:
        \\      query: "zzzz_nonexistent_term"
        \\    expect:
        \\      succeeded: true
        \\      max_total_tokens: 0
        \\      node_status:
        \\        synth: skipped
        \\        check: skipped
        \\      outputs:
        \\        answer: "fallback-answer"
        \\  - name: retry-and-budget-trip
        \\    inputs:
        \\      query: "Offline eval"
        \\    mocks:
        \\      synth:
        \\        failure: "rate limit 429"
        \\        usage:
        \\          model: gpt-4o-mini
        \\          input_tokens: 300
        \\          output_tokens: 250
        \\    expect:
        \\      succeeded: false
        \\      budget_exceeded: "max_total_tokens"
        \\      node_status:
        \\        synth: failed
        \\        check: skipped
    ;

    const wf = try workflow.parse(a, wf_yaml, &diag);
    const suite = try parseSuite(a, suite_yaml, &diag);

    var sink_buf: [256]u8 = undefined;
    var null_writer: Io.Writer = .fixed(&sink_buf);
    var logger: Logger = .{ .writer = &null_writer };
    const engine: Engine = .{
        .executors = test_executors,
        .concurrency = 2,
        .logger = &logger,
    };

    const native_rep = try runNative(a, testing.io, engine, wf, suite, &diag);
    const portable_rep = try runPortable(a, wf, suite, &diag);

    try testing.expect(native_rep.passed);
    try testing.expectEqual(@as(usize, 4), native_rep.total_cases);
    try testing.expectEqual(@as(usize, 4), native_rep.passed_cases);
    try testing.expectEqual(@as(usize, 0), native_rep.failed_cases);
    try testing.expectEqual(@as(usize, 1), native_rep.cases[1].cached);
    try testing.expectEqual(@as(u64, 0), native_rep.cases[1].total_tokens);

    // Parity between native and portable evaluation reports
    try testing.expectEqual(native_rep.passed, portable_rep.passed);
    try testing.expectEqual(native_rep.passed_cases, portable_rep.passed_cases);
    for (native_rep.cases, portable_rep.cases) |nc, pc| {
        try testing.expectEqualStrings(nc.name, pc.name);
        try testing.expectEqual(nc.passed, pc.passed);
        try testing.expectEqual(nc.succeeded, pc.succeeded);
        try testing.expectEqual(nc.cached, pc.cached);
        try testing.expectEqual(nc.total_tokens, pc.total_tokens);
        try testing.expectEqual(nc.outputs.len, pc.outputs.len);
    }

    const txt = try render(a, native_rep, .text);
    try testing.expect(std.mem.indexOf(u8, txt, "[PASS] high-confidence-miss") != null);
    try testing.expect(std.mem.indexOf(u8, txt, "1 cached") != null);
    try testing.expect(std.mem.indexOf(u8, txt, "result: PASS") != null);

    const js = try render(a, portable_rep, .json);
    const parsed_js = try std.json.parseFromSliceLeaky(std.json.Value, a, js, .{});
    try testing.expect(parsed_js.object.get("passed").?.bool);
    try testing.expectEqual(@as(i64, 4), parsed_js.object.get("passed_cases").?.integer);
}

test "mocked nodes never read environment secret variables and runPortable rejects unmocked external nodes" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: []const u8 = "";

    const wf = try workflow.parse(a,
        \\name: secret-isolation
        \\outputs:
        \\  reply:
        \\    node: secret_llm
        \\nodes:
        \\  - id: secret_http
        \\    type: http
        \\    with:
        \\      url: "https://api.example.test/data"
        \\      headers:
        \\        Authorization: "Bearer env:TOP_SECRET_HTTP_TOKEN"
        \\  - id: secret_llm
        \\    type: llm
        \\    depends_on: [secret_http]
        \\    with:
        \\      provider: openai
        \\      model: gpt-4o-mini
        \\      api_key_env: "TOP_SECRET_OPENAI_KEY"
        \\      prompt: "Summarize {{secret_http}}"
    , &diag);

    // Portable runner rejects unmocked external nodes upfront with actionable message.
    const unmocked_suite = try parseSuite(a,
        \\cases:
        \\  - name: forgot-mocks
        \\    expect:
        \\      succeeded: true
    , &diag);
    try testing.expectError(error.InvalidSuite, runPortable(a, wf, unmocked_suite, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "requires a \"mocks\" entry") != null);

    // Native runner with spy transport proving zero getenv / network calls when mocked.
    const Spy = struct {
        var getenv_calls: std.atomic.Value(usize) = .init(0);
        var fetch_calls: std.atomic.Value(usize) = .init(0);

        fn getenvFn(_: ?*const anyopaque, _: []const u8) ?[]const u8 {
            _ = getenv_calls.fetchAdd(1, .monotonic);
            return null;
        }

        fn fetchFn(
            _: ?*const anyopaque,
            _: Allocator,
            _: Io,
            _: http_transport.Request,
            diag_out: *[]const u8,
        ) http_transport.Error!http_transport.Response {
            diag_out.* = "spy fetch";
            _ = fetch_calls.fetchAdd(1, .monotonic);
            return error.TransportFailed;
        }

        const transport: http_transport.Transport = .{
            .fetchFn = fetchFn,
            .getenvFn = getenvFn,
        };
    };
    Spy.getenv_calls.store(0, .monotonic);
    Spy.fetch_calls.store(0, .monotonic);

    const spy_executors: std.StaticStringMap(Executor) = .initComptime(.{
        .{ "http", http_exec.custom(&Spy.transport) },
        .{ "llm", llm_exec.custom(&Spy.transport) },
    });

    var sink_buf: [256]u8 = undefined;
    var null_writer: Io.Writer = .fixed(&sink_buf);
    var logger: Logger = .{ .writer = &null_writer };
    const engine: Engine = .{
        .executors = spy_executors,
        .concurrency = 2,
        .logger = &logger,
    };

    const mocked_suite = try parseSuite(a,
        \\cases:
        \\  - name: isolated
        \\    mocks:
        \\      secret_http: "payload"
        \\      secret_llm: "summary"
        \\    expect:
        \\      succeeded: true
        \\      outputs:
        \\        reply: "summary"
    , &diag);

    const rep = try runNative(a, testing.io, engine, wf, mocked_suite, &diag);
    try testing.expect(rep.passed);
    try testing.expectEqual(@as(usize, 0), Spy.getenv_calls.load(.monotonic));
    try testing.expectEqual(@as(usize, 0), Spy.fetch_calls.load(.monotonic));
}

test "evaluateReport records structured assertion failures and text render includes diff lines" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: []const u8 = "";

    const wf = try workflow.parse(a,
        \\name: fail-demo
        \\outputs:
        \\  out:
        \\    node: t
        \\nodes:
        \\  - id: t
        \\    type: template
        \\    with:
        \\      template: '{"score": 0.2}'
    , &diag);

    const suite = try parseSuite(a,
        \\cases:
        \\  - name: failing-assertions
        \\    expect:
        \\      outputs:
        \\        out:
        \\          pointer: /score
        \\          gte: 0.8
    , &diag);

    const rep = try runPortable(a, wf, suite, &diag);
    try testing.expect(!rep.passed);
    try testing.expectEqual(@as(usize, 1), rep.failed_cases);
    try testing.expectEqual(@as(usize, 1), rep.cases[0].failures.len);
    try testing.expectEqualStrings("output", rep.cases[0].failures[0].kind);
    try testing.expectEqualStrings("out", rep.cases[0].failures[0].target.?);
    try testing.expectEqualStrings("/score", rep.cases[0].failures[0].pointer.?);

    const txt = try render(a, rep, .text);
    try testing.expect(std.mem.indexOf(u8, txt, "[FAIL] failing-assertions") != null);
    try testing.expect(std.mem.indexOf(u8, txt, "result: FAIL") != null);
}

test "expect.outputs evaluates starts_with, ends_with, and is_empty predicates" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: []const u8 = "";

    const wf = try workflow.parse(a,
        \\name: string-ops-eval
        \\outputs:
        \\  payload:
        \\    node: emit
        \\nodes:
        \\  - id: emit
        \\    type: template
        \\    with:
        \\      template: '{"header":"REPORT-2026","footer":"END-OK","items":[],"filled":[1]}'
    , &diag);

    const suite = try parseSuite(a,
        \\cases:
        \\  - name: pass-extended-ops
        \\    expect:
        \\      outputs:
        \\        payload:
        \\          - pointer: /header
        \\            starts_with: "REPORT-"
        \\          - pointer: /footer
        \\            ends_with: "-OK"
        \\          - pointer: /items
        \\            is_empty: true
        \\          - pointer: /filled
        \\            is_empty: false
        \\          - pointer: /missing
        \\            is_empty: true
    , &diag);

    const rep = try runPortable(a, wf, suite, &diag);
    try testing.expect(rep.passed);
    try testing.expectEqual(@as(usize, 1), rep.passed_cases);
}

test "parseSuite expands defaults and Cartesian matrix sweeps and rejects invalid matrices or collisions" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: []const u8 = "";

    const suite = try parseSuite(a,
        \\name: matrix-defaults-suite
        \\defaults:
        \\  inputs:
        \\    region: "eu"
        \\    min_score: 0.5
        \\  mocks:
        \\    fetch_docs: "default-docs"
        \\    synth:
        \\      output: "default-synth"
        \\      duration_ms: 15
        \\  expect:
        \\    succeeded: true
        \\    max_duration_ms: 100
        \\    fallbacks_used: 0
        \\    node_status:
        \\      fetch_docs: succeeded
        \\    node_fallback:
        \\      synth: false
        \\    outputs:
        \\      region_out: "eu"
        \\      summary: "base"
        \\cases:
        \\  - name: sweep
        \\    matrix:
        \\      tier: [pro, free]
        \\      min_score: [0.6, 0.9]
        \\    inputs:
        \\      min_score: "{{matrix.min_score}}"
        \\      label: "tier={{matrix.tier}}"
        \\    mocks:
        \\      synth:
        \\        output:
        \\          tier: "{{matrix.tier}}"
        \\          threshold: "{{matrix.min_score}}"
        \\        duration_ms: 25
        \\    expect:
        \\      outputs:
        \\        summary:
        \\          contains: "{{matrix.tier}}"
        \\  - name: "custom-{{matrix.mode}}"
        \\    matrix:
        \\      mode: [fast, safe]
        \\    expect:
        \\      fallbacks_used: 1
        \\      node_fallback:
        \\        synth: true
    , &diag);

    try testing.expectEqual(@as(usize, 6), suite.cases.len);
    // Deterministic row-major Cartesian expansion with auto-suffixed names:
    try testing.expectEqualStrings("sweep [tier=pro, min_score=0.6]", suite.cases[0].name);
    try testing.expectEqualStrings("sweep [tier=pro, min_score=0.9]", suite.cases[1].name);
    try testing.expectEqualStrings("sweep [tier=free, min_score=0.6]", suite.cases[2].name);
    try testing.expectEqualStrings("sweep [tier=free, min_score=0.9]", suite.cases[3].name);
    // Explicit `{{matrix.*}}` in name avoids auto-suffix:
    try testing.expectEqualStrings("custom-fast", suite.cases[4].name);
    try testing.expectEqualStrings("custom-safe", suite.cases[5].name);

    // Defaults inherited + overridden accurately:
    try testing.expectEqualStrings("eu", suite.cases[0].inputs.get("region").?.string);
    try testing.expectApproxEqAbs(@as(f64, 0.6), suite.cases[0].inputs.get("min_score").?.float, 1e-9);
    try testing.expectEqualStrings("tier=pro", suite.cases[0].inputs.get("label").?.string);
    try testing.expectEqual(@as(usize, 2), suite.cases[0].mocks.len);
    try testing.expectEqualStrings("default-docs", findMock(suite.cases[0].mocks, "fetch_docs").?.output);
    try testing.expectEqual(@as(u64, 25), findMock(suite.cases[0].mocks, "synth").?.duration_ms.?);
    // Structured JSON mock output preserved float scalar type from matrix:
    const synth_json = try std.json.parseFromSliceLeaky(std.json.Value, a, findMock(suite.cases[0].mocks, "synth").?.output, .{});
    try testing.expectEqualStrings("pro", synth_json.object.get("tier").?.string);
    try testing.expectApproxEqAbs(@as(f64, 0.6), synth_json.object.get("threshold").?.float, 1e-9);

    // Expect outputs merged by output key (`region_out` kept from defaults, `summary` replaced by case):
    try testing.expectEqual(@as(usize, 2), suite.cases[0].expect.outputs.len);
    try testing.expectEqualStrings("region_out", suite.cases[0].expect.outputs[0].output);
    try testing.expectEqualStrings("summary", suite.cases[0].expect.outputs[1].output);
    try testing.expectEqual(@as(u64, 100), suite.cases[0].expect.max_duration_ms.?);
    try testing.expectEqual(@as(usize, 0), suite.cases[0].expect.fallbacks_used.?);
    try testing.expectEqual(@as(usize, 1), suite.cases[4].expect.fallbacks_used.?);
    try testing.expectEqual(true, suite.cases[4].expect.node_fallback[0].fallback_used);

    // Reject unknown matrix axis placeholder
    try testing.expectError(error.InvalidSuite, parseSuite(a,
        \\cases:
        \\  - name: bad-axis
        \\    matrix:
        \\      a: [1, 2]
        \\    inputs:
        \\      x: "{{matrix.missing}}"
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "unknown matrix axis \"missing\"") != null);

    // Reject matrix placeholder when case has no matrix
    try testing.expectError(error.InvalidSuite, parseSuite(a,
        \\cases:
        \\  - name: no-matrix
        \\    mocks:
        \\      n1: "{{matrix.a}}"
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "without a matrix") != null);

    // Reject > 256 Cartesian combinations upfront
    try testing.expectError(error.InvalidSuite, parseSuite(a,
        \\cases:
        \\  - name: huge
        \\    matrix:
        \\      a: [1, 2, 3, 4, 5, 6, 7, 8]
        \\      b: [1, 2, 3, 4, 5, 6, 7, 8]
        \\      c: [1, 2, 3, 4, 5]
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "320 combinations (maximum 256)") != null);

    // Reject duplicate expanded case names when templated name omits a second axis
    try testing.expectError(error.InvalidSuite, parseSuite(a,
        \\cases:
        \\  - name: "only-{{matrix.a}}"
        \\    matrix:
        \\      a: [x]
        \\      b: [1, 2]
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "duplicate case name \"only-x\"") != null);

    // Reject collision between auto-suffixed matrix case name and explicit case name
    try testing.expectError(error.InvalidSuite, parseSuite(a,
        \\cases:
        \\  - name: "collide [k=v]"
        \\  - name: collide
        \\    matrix:
        \\      k: [v]
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "duplicate case name \"collide [k=v]\"") != null);
}

test "runNativeOptions and runPortableOptions match on extract+map, on_error fallback, simulated duration_ms budget, and filter" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: []const u8 = "";

    const wf_yaml =
        \\name: resilient-extract-map-test
        \\budget:
        \\  max_duration_ms: 200
        \\inputs:
        \\  min_score:
        \\    type: number
        \\    default: 0.5
        \\outputs:
        \\  bullets:
        \\    node: format_items
        \\    default: "TIMEOUT"
        \\nodes:
        \\  - id: ask_llm
        \\    type: llm
        \\    retry:
        \\      max_attempts: 2
        \\      backoff_ms: 20
        \\    on_error:
        \\      policy: fallback
        \\      fallback: '```json\n[{"title":"Fallback Doc","score":0.95},{"title":"Low","score":0.1}]\n```'
        \\    with:
        \\      provider: openai
        \\      model: gpt-4o-mini
        \\      prompt: "List items"
        \\  - id: pull_json
        \\    type: extract
        \\    depends_on: [ask_llm]
        \\    with:
        \\      from: ask_llm
        \\      mode: json
        \\  - id: format_items
        \\    type: map
        \\    depends_on: [pull_json]
        \\    with:
        \\      from: pull_json
        \\      where:
        \\        pointer: /score
        \\        gte: 0.5
        \\      sort_by:
        \\        pointer: /score
        \\        order: desc
        \\      template: "- {{item.title}}"
        \\      join_separator: "\n"
    ;

    const suite_yaml =
        \\name: resilient-matrix
        \\defaults:
        \\  expect:
        \\    succeeded: true
        \\    budget_exceeded: false
        \\    max_duration_ms: 150
        \\cases:
        \\  - name: prose-extract
        \\    matrix:
        \\      doc: ["Alpha", "Beta"]
        \\    mocks:
        \\      ask_llm:
        \\        output: "Here is your JSON:\n```json\n[{\"title\":\"{{matrix.doc}}\",\"score\":0.88},{\"title\":\"Noise\",\"score\":0.2}]\n```\nDone!"
        \\        duration_ms: 40
        \\    expect:
        \\      fallbacks_used: 0
        \\      node_fallback:
        \\        ask_llm: false
        \\      outputs:
        \\        bullets: "- {{matrix.doc}}"
        \\  - name: llm-outage-recovers-via-fallback
        \\    mocks:
        \\      ask_llm:
        \\        failure: "upstream 503"
        \\        duration_ms: 30
        \\    expect:
        \\      fallbacks_used: 1
        \\      max_duration_ms: 100
        \\      node_status:
        \\        ask_llm: succeeded
        \\        format_items: succeeded
        \\      node_fallback:
        \\        ask_llm: true
        \\      outputs:
        \\        bullets: "- Fallback Doc"
        \\  - name: simulated-deadline-trip
        \\    mocks:
        \\      ask_llm:
        \\        failure: "slow timeout"
        \\        duration_ms: 120
        \\    expect:
        \\      succeeded: false
        \\      budget_exceeded: "max_duration_ms"
        \\      max_duration_ms: 300
        \\      fallbacks_used: 0
        \\      node_status:
        \\        ask_llm: failed
        \\        pull_json: skipped
        \\        format_items: skipped
        \\      node_fallback:
        \\        ask_llm: false
    ;

    const wf = try workflow.parse(a, wf_yaml, &diag);
    const suite = try parseSuite(a, suite_yaml, &diag);

    var sink_buf: [256]u8 = undefined;
    var null_writer: Io.Writer = .fixed(&sink_buf);
    var logger: Logger = .{ .writer = &null_writer };
    const engine: Engine = .{
        .executors = test_executors,
        .concurrency = 4,
        .logger = &logger,
    };

    const native_rep = try runNativeOptions(a, testing.io, engine, wf, suite, .{}, &diag);
    const portable_rep = try runPortableOptions(a, wf, suite, .{}, &diag);

    try testing.expect(native_rep.passed);
    try testing.expectEqual(@as(usize, 4), native_rep.total_cases);
    try testing.expectEqual(@as(usize, 4), native_rep.passed_cases);
    try testing.expectEqual(@as(usize, 1), native_rep.fallbacks_used);

    // Verify native vs portable parity across every expanded case
    try testing.expectEqual(native_rep.passed, portable_rep.passed);
    try testing.expectEqual(native_rep.total_cases, portable_rep.total_cases);
    try testing.expectEqual(native_rep.fallbacks_used, portable_rep.fallbacks_used);
    for (native_rep.cases, portable_rep.cases) |nc, pc| {
        try testing.expectEqualStrings(nc.name, pc.name);
        try testing.expectEqual(nc.passed, pc.passed);
        try testing.expectEqual(nc.succeeded, pc.succeeded);
        try testing.expectEqual(nc.fallbacks_used, pc.fallbacks_used);
        try testing.expectEqual(nc.duration_us, pc.duration_us);
        try testing.expectEqual(nc.budget_exceeded != null, pc.budget_exceeded != null);
        try testing.expectEqual(nc.outputs.len, pc.outputs.len);
        for (nc.outputs, pc.outputs) |no, po| {
            try testing.expectEqualStrings(no.name, po.name);
            try testing.expectEqualStrings(no.value, po.value);
        }
    }
    // Check simulated retry + attempt duration math:
    // Case 2 (`llm-outage-recovers-via-fallback`): attempt 1 (30ms) + retry backoff (20ms) + attempt 2 (30ms) = 80ms = 80_000us!
    try testing.expectEqual(@as(u64, 80_000), native_rep.cases[2].duration_us);
    try testing.expect(native_rep.cases[2].results[0].fallback_used);

    // Substring filter selects only matching expanded case(s)
    const filtered_rep = try runPortableOptions(a, wf, suite, .{ .filter = "doc=Beta" }, &diag);
    try testing.expect(filtered_rep.passed);
    try testing.expectEqual(@as(usize, 1), filtered_rep.total_cases);
    try testing.expectEqualStrings("prose-extract [doc=Beta]", filtered_rep.cases[0].name);

    // Zero-match filter returns passed: true, total_cases: 0 cleanly
    const empty_rep = try runNativeOptions(a, testing.io, engine, wf, suite, .{ .filter = "no-such-case-xyz" }, &diag);
    try testing.expect(empty_rep.passed);
    try testing.expectEqual(@as(usize, 0), empty_rep.total_cases);
    const empty_txt = try render(a, empty_rep, .text);
    try testing.expect(std.mem.indexOf(u8, empty_txt, "(no cases matched filter)") != null);

    // Upfront full-suite validation still rejects invalid unfiltered cases even when filtered out!
    const bad_suite = try parseSuite(a,
        \\cases:
        \\  - name: keep-me
        \\    mocks:
        \\      ask_llm: '[{"title":"Ok","score":0.9}]'
        \\  - name: broken-case
        \\    mocks:
        \\      ask_llm: '[{"title":"Ok","score":0.9}]'
        \\    expect:
        \\      node_fallback:
        \\        nonexistent_node: true
    , &diag);
    try testing.expectError(
        error.InvalidSuite,
        runPortableOptions(a, wf, bad_suite, .{ .filter = "keep-me" }, &diag),
    );
    try testing.expect(std.mem.indexOf(u8, diag, "expect.node_fallback references unknown node \"nonexistent_node\"") != null);
}
