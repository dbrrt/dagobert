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
};

pub const NamedMock = struct {
    node: []const u8,
    mock: NodeMock,
};

pub const NodeStatusAssertion = struct {
    node: []const u8,
    status: Scheduler.Status,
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
    node_status: []const NodeStatusAssertion = &.{},
    outputs: []const OutputAssertion = &.{},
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
    duration_us: u64 = 0,
    cases: []const CaseReport,
};

/// Decodes and validates a single YAML evaluation suite. Rejects unknown
/// fields, duplicate case names, duplicate mock/status/output keys, and empty
/// case lists before running anything.
pub fn parseSuite(arena: Allocator, source: []const u8, diag: *[]const u8) error{ InvalidSuite, OutOfMemory }!Suite {
    const decoder: SuiteDecoder = .{ .arena = arena, .diag = diag };
    const root = yaml.parse(arena, source, diag) catch |err| switch (err) {
        error.InvalidYaml => return error.InvalidSuite,
        error.OutOfMemory => |e| return e,
    } orelse return decoder.fail("eval suite is empty", .{});

    var suite: Suite = .{ .cases = &.{} };
    var saw_cases = false;

    const Field = enum { name, description, workflow, share_cache, cases };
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
            .cases => {
                saw_cases = true;
                if (entry.node.data != .sequence or entry.node.data.sequence.len == 0) {
                    return decoder.fail("line {d}: cases must be a non-empty list", .{entry.node.line});
                }
                const items = entry.node.data.sequence;
                const cases = try arena.alloc(Case, items.len);
                for (items, cases, 0..) |item, *dst, idx| {
                    const parsed_case = try decoder.oneCase(item);
                    for (cases[0..idx]) |prev| {
                        if (std.mem.eql(u8, prev.name, parsed_case.name)) {
                            return decoder.fail("line {d}: duplicate case name \"{s}\"", .{ item.line, parsed_case.name });
                        }
                    }
                    dst.* = parsed_case;
                }
                suite.cases = cases;
            },
        }
    }

    if (!saw_cases or suite.cases.len == 0) {
        return decoder.fail("eval suite has no cases", .{});
    }
    return suite;
}

/// Validates upfront that every case's `inputs` conform to `wf.inputs`, every
/// `mocks` and `expect.node_status` node ID exists in `wf.nodes`, and every
/// `expect.outputs` key is declared in `wf.outputs`.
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
    try validateNativeWorkflowUpfront(arena, base_engine, wf, suite, diag);
    try validateSuiteAgainstWorkflow(arena, suite, wf, diag);

    var shared_cache: ?Cache = if (suite.share_cache) Cache.init(arena) else null;
    defer if (shared_cache) |*sc| sc.deinit();

    const suite_start: Io.Timestamp = .now(io, .awake);
    const case_reports = try arena.alloc(CaseReport, suite.cases.len);
    var passed_cases: usize = 0;

    for (suite.cases, case_reports) |c, *dst| {
        var case_arena: std.heap.ArenaAllocator = .init(arena);
        defer case_arena.deinit();
        const ca = case_arena.allocator();

        const case_executors = try buildMockedExecutorMap(ca, base_engine.executors, wf, c.mocks);
        const case_engine: Engine = .{
            .executors = case_executors,
            .concurrency = base_engine.concurrency,
            .logger = base_engine.logger,
        };

        const case_start: Io.Timestamp = .now(io, .awake);
        var run_diag: []const u8 = "";
        const report = case_engine.runOptions(ca, io, wf, .{
            .inputs = c.inputs,
            .cache = if (shared_cache) |*sc| sc else null,
        }, &run_diag) catch |err| switch (err) {
            error.InvalidWorkflow => {
                diag.* = try arena.dupe(u8, run_diag);
                return error.InvalidWorkflow;
            },
            error.InvalidCheckpoint => unreachable,
            error.OutOfMemory => return error.OutOfMemory,
        };
        const dur_us = elapsedUs(io, case_start);

        const failures = try evaluateReport(ca, c.expect, report);
        const cloned = try cloneCaseReport(arena, c.name, dur_us, report, failures);
        if (cloned.passed) passed_cases += 1;
        dst.* = cloned;
    }

    const total_dur_us = elapsedUs(io, suite_start);
    const failed_cases = suite.cases.len - passed_cases;
    return .{
        .suite = if (suite.name.len > 0) suite.name else wf.name,
        .workflow = wf.name,
        .share_cache = suite.share_cache,
        .passed = failed_cases == 0,
        .total_cases = suite.cases.len,
        .passed_cases = passed_cases,
        .failed_cases = failed_cases,
        .duration_us = total_dur_us,
        .cases = case_reports,
    };
}

/// Pure sans-I/O evaluation runner for WASM and offline sandboxes. Executes all
/// portable zero-hop built-ins (`template`, `json`, `guard`, `coalesce`, `rank`,
/// `switch`, `chunk`, `aggregate`) directly and requires `mocks` entries for
/// reachable external worker nodes (`llm`, `embed`, `http`, `shell`, or custom).
pub fn runPortable(
    arena: Allocator,
    wf: workflow.Workflow,
    suite: Suite,
    diag: *[]const u8,
) Error!SuiteReport {
    const graph = try validatePortableWorkflowUpfront(arena, wf, suite, diag);
    try validateSuiteAgainstWorkflow(arena, suite, wf, diag);
    try checkUnconditionalExternalMocks(arena, wf, graph, suite, diag);

    var shared_cache: ?Cache = if (suite.share_cache) Cache.init(arena) else null;
    defer if (shared_cache) |*sc| sc.deinit();

    const case_reports = try arena.alloc(CaseReport, suite.cases.len);
    var passed_cases: usize = 0;

    for (suite.cases, case_reports) |c, *dst| {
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

            const outcome: Executor.Outcome = if (findMock(c.mocks, job.node.id)) |m|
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

            switch (try scheduler.completeOutcome(ca, job.index, outcome)) {
                .finished => |res| {
                    if (res.status == .succeeded and job.node.cache) {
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
                    _ = try scheduler.releaseRetry(ca, r.index);
                },
            }
        }

        while (scheduler.takeSkipped()) |_| {}
        const report = try scheduler.finish(ca);
        const failures = try evaluateReport(ca, c.expect, report);
        const cloned = try cloneCaseReport(arena, c.name, 0, report, failures);
        if (cloned.passed) passed_cases += 1;
        dst.* = cloned;
    }

    const failed_cases = suite.cases.len - passed_cases;
    return .{
        .suite = if (suite.name.len > 0) suite.name else wf.name,
        .workflow = wf.name,
        .share_cache = suite.share_cache,
        .passed = failed_cases == 0,
        .total_cases = suite.cases.len,
        .passed_cases = passed_cases,
        .failed_cases = failed_cases,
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

    fn oneCase(d: SuiteDecoder, source: *const yaml.Node) DecodeError!Case {
        if (source.data != .mapping) {
            return d.fail("line {d}: case must be a mapping", .{source.line});
        }
        var c: Case = .{ .name = "" };
        var saw_name = false;

        const Field = enum { name, description, inputs, mocks, expect };
        for (source.data.mapping) |entry| {
            switch (std.meta.stringToEnum(Field, entry.key) orelse
                return d.unknownField(entry, "case")) {
                .name => {
                    c.name = try d.nonEmptyString(entry.node, "case.name");
                    saw_name = true;
                },
                .description => {
                    c.description = try d.string(entry.node, "case.description");
                },
                .inputs => {
                    if (entry.node.value != .null) {
                        if (entry.node.data != .mapping or entry.node.value != .object) {
                            return d.fail("line {d}: case.inputs must be a mapping", .{entry.node.line});
                        }
                        c.inputs = entry.node.value.object;
                    }
                },
                .mocks => {
                    if (entry.node.value != .null) {
                        c.mocks = try d.nodeMocks(entry.node);
                    }
                },
                .expect => {
                    if (entry.node.value != .null) {
                        c.expect = try d.expectation(entry.node);
                    }
                },
            }
        }

        if (!saw_name or c.name.len == 0) {
            return d.fail("line {d}: case requires a non-empty \"name\"", .{source.line});
        }
        return c;
    }

    fn nodeMocks(d: SuiteDecoder, source: *const yaml.Node) DecodeError![]const NamedMock {
        if (source.data != .mapping) {
            return d.fail("line {d}: mocks must be a mapping", .{source.line});
        }
        const entries = source.data.mapping;
        const list = try d.arena.alloc(NamedMock, entries.len);
        for (entries, list) |entry, *dst| {
            if (std.mem.trim(u8, entry.key, &std.ascii.whitespace).len == 0) {
                return d.fail("line {d}: mock node ID must be non-empty", .{entry.line});
            }
            dst.* = .{
                .node = entry.key,
                .mock = try d.oneMock(entry.key, entry.node),
            };
        }
        return list;
    }

    fn oneMock(d: SuiteDecoder, node_id: []const u8, source: *const yaml.Node) DecodeError!NodeMock {
        if (source.value == .null) {
            return d.fail("line {d}: mock for node \"{s}\" cannot be null", .{ source.line, node_id });
        }
        if (source.data == .scalar) {
            return .{ .output = source.data.scalar };
        }
        if (source.data != .mapping) {
            return d.fail("line {d}: mock for node \"{s}\" must be a mapping or scalar", .{ source.line, node_id });
        }

        var mock: NodeMock = .{};
        var saw_output = false;
        var saw_failure = false;
        var saw_usage = false;

        const Field = enum { output, failure, usage };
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
                    mock.output = if (entry.node.data == .scalar)
                        entry.node.data.scalar
                    else
                        try std.json.Stringify.valueAlloc(d.arena, entry.node.value, .{});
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
            }
        }

        if (saw_output and saw_failure) {
            return d.fail("line {d}: mock \"{s}\" cannot specify both \"output\" and \"failure\"", .{ source.line, node_id });
        }
        if (!saw_output and !saw_failure and !saw_usage) {
            return d.fail("line {d}: mock \"{s}\" must specify \"output\", \"failure\", or \"usage\"", .{ source.line, node_id });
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
        const Field = enum { succeeded, budget_exceeded, max_total_tokens, node_status, outputs };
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
                .node_status => {
                    exp.node_status = try d.nodeStatusAssertions(entry.node);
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
