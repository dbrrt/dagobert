//! The declarative workflow format.

const std = @import("std");
const Executor = @import("Executor.zig");
const yaml = @import("yaml.zig");
const Allocator = std.mem.Allocator;

/// Supported runtime types for declared workflow `inputs`.
pub const InputType = enum {
    string,
    integer,
    number,
    boolean,
    json,
};

/// Schema for one workflow-level input parameter.
pub const InputSpec = struct {
    name: []const u8,
    type: InputType = .string,
    required: bool = true,
    default: ?[]const u8 = null,
    description: []const u8 = "",
};

/// Schema for one declared workflow-level output projection.
pub const OutputSpec = struct {
    name: []const u8,
    node: []const u8,
    /// Optional RFC 6901 JSON Pointer extracted from `node`'s JSON output.
    pointer: ?[]const u8 = null,
    /// Optional fallback value emitted when `node` was condition-skipped or `pointer` is absent.
    default: ?[]const u8 = null,
    /// When true, omits this entry from resolved outputs if unavailable and no `default` is set.
    optional: bool = false,
    description: []const u8 = "",
};

/// Controls how a node waits for upstream dependencies when conditional
/// branches (`when`) are present.
pub const JoinMode = enum {
    /// All dependencies must succeed (default).
    all,
    /// Waits for all dependencies to settle; runs if at least one succeeded and
    /// none failed.
    any,
};

pub const WhenSource = union(enum) {
    node: []const u8,
    input: []const u8,
};

pub const WhenOp = union(enum) {
    equals: []const u8,
    not_equals: []const u8,
    contains: []const u8,
    starts_with: []const u8,
    ends_with: []const u8,
    in: []const []const u8,
    exists: bool,
    is_empty: bool,
    gt: f64,
    gte: f64,
    lt: f64,
    lte: f64,
};

/// Structured sans-I/O predicate deciding whether a ready node executes or
/// transitions to condition-skipped.
pub const WhenPredicate = struct {
    source: WhenSource,
    /// Optional RFC 6901 JSON Pointer applied to the source value before testing.
    pointer: ?[]const u8 = null,
    op: WhenOp,
};

/// Declarative workflow-wide token and wall-clock expenditure limits enforced by `Scheduler`.
pub const TokenBudget = struct {
    max_input_tokens: ?u64 = null,
    max_output_tokens: ?u64 = null,
    max_total_tokens: ?u64 = null,
    max_duration_ms: ?u64 = null,

    pub fn jsonStringify(b: TokenBudget, jw: anytype) !void {
        try jw.beginObject();
        if (b.max_input_tokens) |v| {
            try jw.objectField("max_input_tokens");
            try jw.write(v);
        }
        if (b.max_output_tokens) |v| {
            try jw.objectField("max_output_tokens");
            try jw.write(v);
        }
        if (b.max_total_tokens) |v| {
            try jw.objectField("max_total_tokens");
            try jw.write(v);
        }
        if (b.max_duration_ms) |v| {
            try jw.objectField("max_duration_ms");
            try jw.write(v);
        }
        try jw.endObject();
    }
};

/// A named set of nodes forming a DAG, with optional typed workflow inputs and declared outputs.
pub const Workflow = struct {
    name: []const u8,
    inputs: []const InputSpec = &.{},
    outputs: []const OutputSpec = &.{},
    budget: ?TokenBudget = null,
    nodes: []const Node,
};

/// Declarative retry and exponential backoff configuration for a node.
pub const RetryPolicy = struct {
    max_attempts: u32 = 1,
    backoff_ms: u64 = 0,
    max_backoff_ms: ?u64 = null,
};

/// Declarative failure recovery policy applied after configured retries exhaust.
pub const ErrorPolicy = union(enum) {
    fail,
    fallback: []const u8,
};

/// One unit of work. `type` selects the executor, which interprets `with`.
pub const Node = struct {
    id: []const u8,
    type: []const u8,
    depends_on: []const []const u8 = &.{},
    when: ?WhenPredicate = null,
    join: JoinMode = .all,
    cache: bool = false,
    timeout_ms: ?u64 = null,
    retry: RetryPolicy = .{},
    on_error: ErrorPolicy = .fail,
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

    var wf: Workflow = .{ .name = "", .nodes = &.{} };
    for (try decoder.mapping(root, "workflow")) |entry| {
        switch (std.meta.stringToEnum(std.meta.FieldEnum(Workflow), entry.key) orelse
            return decoder.unknownField(entry, "workflow")) {
            .name => wf.name = try decoder.string(entry.node, "name"),
            .inputs => wf.inputs = try decoder.inputSpecs(entry.node),
            .outputs => wf.outputs = try decoder.outputSpecs(entry.node),
            .budget => wf.budget = try decoder.tokenBudget(entry.node),
            .nodes => {
                const items = try decoder.sequence(entry.node, "nodes");
                const nodes = try arena.alloc(Node, items.len);
                for (items, nodes) |item, *node| node.* = try decoder.node(item);
                wf.nodes = nodes;
            },
        }
    }
    if (wf.name.len == 0) return decoder.fail("workflow has no name", .{});
    if (wf.nodes.len == 0) return decoder.fail("workflow has no nodes", .{});

    // Enforce disjoint namespaces between workflow input names and node IDs so
    // `{{inputs.<name>}}` and `{{<name>}}` placeholders are unambiguous.
    for (wf.inputs) |inp| {
        for (wf.nodes) |n| {
            if (std.mem.eql(u8, inp.name, n.id)) {
                return decoder.fail("workflow input \"{s}\" collides with node id \"{s}\"", .{ inp.name, n.id });
            }
        }
    }
    return wf;
}

/// Validates and coerces a CLI `-input key=value` pair into `into` according to
/// the declared `specs` schema.
pub fn parseCliInput(
    arena: Allocator,
    specs: []const InputSpec,
    key: []const u8,
    raw_value: []const u8,
    into: *std.json.ObjectMap,
    diag: *[]const u8,
) Error!void {
    const spec = findInputSpec(specs, key) orelse {
        diag.* = try std.fmt.allocPrint(arena, "unknown workflow input \"{s}\"", .{key});
        return error.InvalidWorkflow;
    };
    const val: std.json.Value = switch (spec.type) {
        .string => .{ .string = raw_value },
        .integer => blk: {
            const parsed = std.fmt.parseInt(i64, raw_value, 10) catch {
                diag.* = try std.fmt.allocPrint(arena, "input \"{s}\" must be an integer, got \"{s}\"", .{ key, raw_value });
                return error.InvalidWorkflow;
            };
            break :blk .{ .integer = parsed };
        },
        .number => blk: {
            if (std.fmt.parseInt(i64, raw_value, 10)) |i| {
                break :blk .{ .integer = i };
            } else |_| {}
            const f = std.fmt.parseFloat(f64, raw_value) catch {
                diag.* = try std.fmt.allocPrint(arena, "input \"{s}\" must be a number, got \"{s}\"", .{ key, raw_value });
                return error.InvalidWorkflow;
            };
            if (!std.math.isFinite(f)) {
                diag.* = try std.fmt.allocPrint(arena, "input \"{s}\" must be a finite number", .{key});
                return error.InvalidWorkflow;
            }
            break :blk .{ .float = f };
        },
        .boolean => blk: {
            if (std.mem.eql(u8, raw_value, "true")) break :blk .{ .bool = true };
            if (std.mem.eql(u8, raw_value, "false")) break :blk .{ .bool = false };
            diag.* = try std.fmt.allocPrint(arena, "input \"{s}\" must be \"true\" or \"false\", got \"{s}\"", .{ key, raw_value });
            return error.InvalidWorkflow;
        },
        .json => std.json.parseFromSliceLeaky(std.json.Value, arena, raw_value, .{}) catch {
            diag.* = try std.fmt.allocPrint(arena, "input \"{s}\" must be valid JSON", .{key});
            return error.InvalidWorkflow;
        },
    };
    try into.put(arena, key, val);
}

/// Validates supplied runtime `provided` values against `specs`, applies
/// defaults, rejects unknown or missing required inputs, and returns canonical
/// sorted `Executor.Input` bindings.
pub fn resolveInputsJson(
    arena: Allocator,
    specs: []const InputSpec,
    provided: std.json.ObjectMap,
    diag: *[]const u8,
) Error![]const Executor.Input {
    for (provided.keys()) |key| {
        if (findInputSpec(specs, key) == null) {
            diag.* = try std.fmt.allocPrint(arena, "unknown workflow input \"{s}\"", .{key});
            return error.InvalidWorkflow;
        }
    }

    var list: std.ArrayList(Executor.Input) = try .initCapacity(arena, specs.len);
    for (specs) |spec| {
        if (provided.get(spec.name)) |val| {
            if (val != .null) {
                const formatted = try validateAndFormatInputValue(arena, spec.name, spec.type, val, diag);
                list.appendAssumeCapacity(.{ .node = spec.name, .output = formatted });
                continue;
            }
        }
        if (spec.default) |def| {
            list.appendAssumeCapacity(.{ .node = spec.name, .output = def });
            continue;
        }
        if (spec.required) {
            diag.* = try std.fmt.allocPrint(arena, "missing required workflow input \"{s}\"", .{spec.name});
            return error.InvalidWorkflow;
        }
        list.appendAssumeCapacity(.{ .node = spec.name, .output = "" });
    }

    std.mem.sort(Executor.Input, list.items, {}, inputLessThan);
    return list.items;
}

pub fn findInputSpec(specs: []const InputSpec, name: []const u8) ?InputSpec {
    for (specs) |s| {
        if (std.mem.eql(u8, s.name, name)) return s;
    }
    return null;
}

/// Validates upfront that every `node.when` predicate references either a direct
/// dependency in `node.depends_on` or a declared workflow input in `wf.inputs`.
pub fn validateWhenCrossRefs(
    arena: Allocator,
    wf: Workflow,
    diag: *[]const u8,
) Error!void {
    for (wf.nodes) |node| {
        const pred = node.when orelse continue;
        switch (pred.source) {
            .node => |ref_node| {
                var in_deps = false;
                for (node.depends_on) |dep| {
                    if (std.mem.eql(u8, dep, ref_node)) {
                        in_deps = true;
                        break;
                    }
                }
                if (!in_deps) {
                    diag.* = try std.fmt.allocPrint(
                        arena,
                        "node \"{s}\": when.node \"{s}\" must be listed in depends_on",
                        .{ node.id, ref_node },
                    );
                    return error.InvalidWorkflow;
                }
            },
            .input => |ref_input| {
                if (findInputSpec(wf.inputs, ref_input) == null) {
                    diag.* = try std.fmt.allocPrint(
                        arena,
                        "node \"{s}\": when.input \"{s}\" is not declared in workflow inputs",
                        .{ node.id, ref_input },
                    );
                    return error.InvalidWorkflow;
                }
            },
        }
    }
}

/// Validates upfront that every declared workflow `output` references an existing
/// node in `wf.nodes`.
pub fn validateOutputCrossRefs(
    arena: Allocator,
    wf: Workflow,
    diag: *[]const u8,
) Error!void {
    for (wf.outputs) |out| {
        var found = false;
        for (wf.nodes) |n| {
            if (std.mem.eql(u8, n.id, out.node)) {
                found = true;
                break;
            }
        }
        if (!found) {
            diag.* = try std.fmt.allocPrint(
                arena,
                "workflow output \"{s}\" references unknown node \"{s}\"",
                .{ out.name, out.node },
            );
            return error.InvalidWorkflow;
        }
    }
}

pub fn validateJsonPointer(ptr: []const u8) bool {
    if (ptr.len == 0) return true;
    if (ptr[0] != '/') return false;
    var i: usize = 0;
    while (i < ptr.len) : (i += 1) {
        if (ptr[i] == '~') {
            if (i + 1 >= ptr.len) return false;
            if (ptr[i + 1] != '0' and ptr[i + 1] != '1') return false;
            i += 1;
        }
    }
    return true;
}

fn inputLessThan(_: void, a: Executor.Input, b: Executor.Input) bool {
    return std.mem.lessThan(u8, a.node, b.node);
}

fn validateAndFormatInputValue(
    arena: Allocator,
    name: []const u8,
    expected: InputType,
    val: std.json.Value,
    diag: *[]const u8,
) Error![]const u8 {
    return switch (expected) {
        .string => switch (val) {
            .string => |s| s,
            else => {
                diag.* = try std.fmt.allocPrint(arena, "input \"{s}\" must be a string", .{name});
                return error.InvalidWorkflow;
            },
        },
        .integer => switch (val) {
            .integer => |i| try std.fmt.allocPrint(arena, "{d}", .{i}),
            else => {
                diag.* = try std.fmt.allocPrint(arena, "input \"{s}\" must be an integer", .{name});
                return error.InvalidWorkflow;
            },
        },
        .number => switch (val) {
            .integer => |i| try std.fmt.allocPrint(arena, "{d}", .{i}),
            .float => |f| blk: {
                if (!std.math.isFinite(f)) {
                    diag.* = try std.fmt.allocPrint(arena, "input \"{s}\" must be a finite number", .{name});
                    return error.InvalidWorkflow;
                }
                break :blk try std.fmt.allocPrint(arena, "{d}", .{f});
            },
            else => {
                diag.* = try std.fmt.allocPrint(arena, "input \"{s}\" must be a number", .{name});
                return error.InvalidWorkflow;
            },
        },
        .boolean => switch (val) {
            .bool => |b| if (b) "true" else "false",
            else => {
                diag.* = try std.fmt.allocPrint(arena, "input \"{s}\" must be a boolean", .{name});
                return error.InvalidWorkflow;
            },
        },
        .json => try std.json.Stringify.valueAlloc(arena, val, .{}),
    };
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

    fn inputSpecs(d: Decoder, source: *const yaml.Node) Error![]const InputSpec {
        const entries = try d.mapping(source, "inputs");
        const specs = try d.arena.alloc(InputSpec, entries.len);
        for (entries, specs, 0..) |entry, *spec, idx| {
            if (!isValidInputName(entry.key)) {
                return d.fail(
                    "line {d}: invalid input name \"{s}\" (must be non-empty without whitespace or '.')",
                    .{ entry.line, entry.key },
                );
            }
            for (entries[0..idx]) |prev| {
                if (std.mem.eql(u8, prev.key, entry.key)) {
                    return d.fail("line {d}: duplicate input \"{s}\"", .{ entry.line, entry.key });
                }
            }
            spec.* = try d.oneInputSpec(entry.key, entry.node);
        }
        return specs;
    }

    fn oneInputSpec(d: Decoder, name: []const u8, source: *const yaml.Node) Error!InputSpec {
        var spec: InputSpec = .{ .name = name };
        var default_node: ?*const yaml.Node = null;
        var explicit_required: ?bool = null;

        if (source.value != .null and source.data != .mapping) {
            return d.fail("line {d}: input \"{s}\" schema must be a mapping", .{ source.line, name });
        }

        const Field = enum { type, required, default, description };
        for (try d.mapping(source, "input")) |entry| {
            switch (std.meta.stringToEnum(Field, entry.key) orelse
                return d.unknownField(entry, "input")) {
                .type => {
                    const t_str = try d.string(entry.node, "type");
                    spec.type = std.meta.stringToEnum(InputType, t_str) orelse return d.fail(
                        "line {d}: input \"{s}\" type must be string, integer, number, boolean, or json",
                        .{ entry.line, name },
                    );
                },
                .required => {
                    if (entry.node.value != .bool) {
                        return d.fail("line {d}: input \"{s}\" required must be a boolean", .{ entry.line, name });
                    }
                    explicit_required = entry.node.value.bool;
                },
                .default => {
                    if (entry.node.value != .null) {
                        default_node = entry.node;
                    }
                },
                .description => {
                    spec.description = try d.string(entry.node, "description");
                },
            }
        }

        if (default_node) |def_n| {
            spec.default = switch (spec.type) {
                .string => if (def_n.data == .scalar)
                    def_n.data.scalar
                else
                    return d.fail("line {d}: default for string input \"{s}\" must be a scalar", .{ def_n.line, name }),
                .integer, .number, .boolean, .json => validateAndFormatInputValue(
                    d.arena,
                    name,
                    spec.type,
                    def_n.value,
                    d.diag,
                ) catch |err| switch (err) {
                    error.InvalidWorkflow => return d.fail("line {d}: invalid default for {s}", .{ def_n.line, d.diag.* }),
                    error.OutOfMemory => |oom| return oom,
                },
            };
        }

        spec.required = explicit_required orelse (spec.default == null);
        return spec;
    }

    fn outputSpecs(d: Decoder, source: *const yaml.Node) Error![]const OutputSpec {
        const entries = try d.mapping(source, "outputs");
        const specs = try d.arena.alloc(OutputSpec, entries.len);
        for (entries, specs, 0..) |entry, *spec, idx| {
            if (!isValidInputName(entry.key)) {
                return d.fail(
                    "line {d}: invalid output name \"{s}\" (must be non-empty without whitespace or '.')",
                    .{ entry.line, entry.key },
                );
            }
            for (entries[0..idx]) |prev| {
                if (std.mem.eql(u8, prev.key, entry.key)) {
                    return d.fail("line {d}: duplicate output \"{s}\"", .{ entry.line, entry.key });
                }
            }
            spec.* = try d.oneOutputSpec(entry.key, entry.node);
        }
        return specs;
    }

    fn oneOutputSpec(d: Decoder, name: []const u8, source: *const yaml.Node) Error!OutputSpec {
        if (source.value == .null) {
            return d.fail("line {d}: output \"{s}\" requires a target node", .{ source.line, name });
        }
        if (source.data == .scalar) {
            if (source.data.scalar.len == 0) {
                return d.fail("line {d}: output \"{s}\" target node must be non-empty", .{ source.line, name });
            }
            return .{ .name = name, .node = source.data.scalar };
        }
        if (source.data != .mapping) {
            return d.fail("line {d}: output \"{s}\" must be a node ID string or mapping", .{ source.line, name });
        }

        var spec: OutputSpec = .{ .name = name, .node = "" };
        const Field = enum { node, pointer, default, optional, description };
        for (source.data.mapping) |entry| {
            switch (std.meta.stringToEnum(Field, entry.key) orelse
                return d.unknownField(entry, "output")) {
                .node => {
                    const n_str = try d.string(entry.node, "output.node");
                    if (n_str.len == 0) {
                        return d.fail("line {d}: output \"{s}\" node must be non-empty", .{ entry.line, name });
                    }
                    spec.node = n_str;
                },
                .pointer => {
                    if (entry.node.value != .null) {
                        const p = try d.string(entry.node, "output.pointer");
                        if (!validateJsonPointer(p)) {
                            return d.fail(
                                "line {d}: output \"{s}\" pointer must be a valid RFC 6901 JSON pointer",
                                .{ entry.line, name },
                            );
                        }
                        spec.pointer = p;
                    }
                },
                .default => {
                    if (entry.node.value != .null) {
                        spec.default = if (entry.node.data == .scalar)
                            entry.node.data.scalar
                        else
                            try std.json.Stringify.valueAlloc(d.arena, entry.node.value, .{});
                    }
                },
                .optional => {
                    if (entry.node.value != .bool) {
                        return d.fail("line {d}: output \"{s}\" optional must be a boolean", .{ entry.line, name });
                    }
                    spec.optional = entry.node.value.bool;
                },
                .description => {
                    spec.description = try d.string(entry.node, "output.description");
                },
            }
        }

        if (spec.node.len == 0) {
            return d.fail("line {d}: output \"{s}\" requires \"node\"", .{ source.line, name });
        }
        return spec;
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
                .when => {
                    if (entry.node.value != .null) {
                        result.when = try d.whenPredicate(entry.node);
                    }
                },
                .join => {
                    if (entry.node.value != .null) {
                        const j_str = try d.string(entry.node, "join");
                        result.join = std.meta.stringToEnum(JoinMode, j_str) orelse
                            return d.fail("line {d}: join must be \"all\" or \"any\"", .{entry.node.line});
                    }
                },
                .cache => {
                    if (entry.node.value != .bool) {
                        return d.fail("line {d}: cache must be a boolean", .{entry.node.line});
                    }
                    result.cache = entry.node.value.bool;
                },
                .timeout_ms => {
                    if (entry.node.value != .null) {
                        result.timeout_ms = try d.positiveU64(entry.node, "timeout_ms", 86_400_000);
                    }
                },
                .retry => {
                    if (entry.node.value != .null) {
                        result.retry = try d.retryPolicy(entry.node);
                    }
                },
                .on_error => {
                    if (entry.node.value != .null) {
                        result.on_error = try d.errorPolicy(entry.node);
                    }
                },
                .with => {
                    _ = try d.mapping(entry.node, "with");
                    if (entry.node.value == .object) result.with = entry.node.value.object;
                },
            }
        }
        return result;
    }

    fn whenPredicate(d: Decoder, source: *const yaml.Node) Error!WhenPredicate {
        if (source.data != .mapping) {
            return d.fail("line {d}: when must be a mapping", .{source.line});
        }
        const Field = enum {
            node,
            input,
            pointer,
            equals,
            not_equals,
            contains,
            starts_with,
            ends_with,
            in,
            exists,
            is_empty,
            gt,
            gte,
            lt,
            lte,
        };
        var src_node: ?[]const u8 = null;
        var src_input: ?[]const u8 = null;
        var pointer: ?[]const u8 = null;
        var op: ?WhenOp = null;
        var op_count: usize = 0;

        for (source.data.mapping) |entry| {
            switch (std.meta.stringToEnum(Field, entry.key) orelse
                return d.unknownField(entry, "when")) {
                .node => {
                    const s = try d.string(entry.node, "when.node");
                    if (s.len == 0) return d.fail("line {d}: when.node must be non-empty", .{entry.line});
                    src_node = s;
                },
                .input => {
                    const s = try d.string(entry.node, "when.input");
                    if (s.len == 0) return d.fail("line {d}: when.input must be non-empty", .{entry.line});
                    src_input = s;
                },
                .pointer => {
                    if (entry.node.value != .null) {
                        const p = try d.string(entry.node, "when.pointer");
                        if (!validateJsonPointer(p)) {
                            return d.fail("line {d}: when.pointer must be a valid RFC 6901 JSON pointer", .{entry.line});
                        }
                        pointer = p;
                    }
                },
                .equals => {
                    op = .{ .equals = try d.nonNullScalar(entry.node, "when.equals") };
                    op_count += 1;
                },
                .not_equals => {
                    op = .{ .not_equals = try d.nonNullScalar(entry.node, "when.not_equals") };
                    op_count += 1;
                },
                .contains => {
                    op = .{ .contains = try d.nonNullScalar(entry.node, "when.contains") };
                    op_count += 1;
                },
                .starts_with => {
                    op = .{ .starts_with = try d.nonNullScalar(entry.node, "when.starts_with") };
                    op_count += 1;
                },
                .ends_with => {
                    op = .{ .ends_with = try d.nonNullScalar(entry.node, "when.ends_with") };
                    op_count += 1;
                },
                .in => {
                    if (entry.node.data != .sequence or entry.node.data.sequence.len == 0) {
                        return d.fail("line {d}: when.in must be a non-empty list of scalars", .{entry.line});
                    }
                    const items = try d.arena.alloc([]const u8, entry.node.data.sequence.len);
                    for (entry.node.data.sequence, items) |it, *dst| {
                        dst.* = try d.nonNullScalar(it, "when.in");
                    }
                    op = .{ .in = items };
                    op_count += 1;
                },
                .exists => {
                    if (entry.node.value != .bool) {
                        return d.fail("line {d}: when.exists must be a boolean", .{entry.line});
                    }
                    op = .{ .exists = entry.node.value.bool };
                    op_count += 1;
                },
                .is_empty => {
                    if (entry.node.value != .bool) {
                        return d.fail("line {d}: when.is_empty must be a boolean", .{entry.line});
                    }
                    op = .{ .is_empty = entry.node.value.bool };
                    op_count += 1;
                },
                .gt => {
                    op = .{ .gt = try d.finiteFloat(entry.node, "when.gt") };
                    op_count += 1;
                },
                .gte => {
                    op = .{ .gte = try d.finiteFloat(entry.node, "when.gte") };
                    op_count += 1;
                },
                .lt => {
                    op = .{ .lt = try d.finiteFloat(entry.node, "when.lt") };
                    op_count += 1;
                },
                .lte => {
                    op = .{ .lte = try d.finiteFloat(entry.node, "when.lte") };
                    op_count += 1;
                },
            }
        }

        if (src_node != null and src_input != null) {
            return d.fail("line {d}: when cannot specify both \"node\" and \"input\"", .{source.line});
        }
        const resolved_source: WhenSource = if (src_node) |n|
            .{ .node = n }
        else if (src_input) |inp|
            .{ .input = inp }
        else
            return d.fail("line {d}: when requires either \"node\" or \"input\"", .{source.line});

        if (op_count == 0) {
            return d.fail(
                "line {d}: when requires an operator (equals, not_equals, contains, starts_with, ends_with, in, exists, is_empty, gt, gte, lt, or lte)",
                .{source.line},
            );
        }
        if (op_count > 1) {
            return d.fail("line {d}: when must specify only one operator", .{source.line});
        }

        return .{
            .source = resolved_source,
            .pointer = pointer,
            .op = op.?,
        };
    }

    fn finiteFloat(d: Decoder, source: *const yaml.Node, what: []const u8) Error!f64 {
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

    fn nonNullScalar(d: Decoder, source: *const yaml.Node, what: []const u8) Error![]const u8 {
        if (source.value == .null or source.data != .scalar) {
            return d.fail("line {d}: {s} must be a non-null scalar", .{ source.line, what });
        }
        return source.data.scalar;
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

    fn positiveU64(d: Decoder, source: *const yaml.Node, what: []const u8, max: u64) Error!u64 {
        if (source.value != .integer or source.value.integer <= 0 or source.value.integer > max) {
            return d.fail("line {d}: {s} must be an integer between 1 and {d}", .{ source.line, what, max });
        }
        return @intCast(source.value.integer);
    }

    fn nonNegativeU64(d: Decoder, source: *const yaml.Node, what: []const u8, max: u64) Error!u64 {
        if (source.value != .integer or source.value.integer < 0 or source.value.integer > max) {
            return d.fail("line {d}: {s} must be an integer between 0 and {d}", .{ source.line, what, max });
        }
        return @intCast(source.value.integer);
    }

    fn retryPolicy(d: Decoder, source: *const yaml.Node) Error!RetryPolicy {
        var policy: RetryPolicy = .{};
        var saw_max_attempts = false;
        for (try d.mapping(source, "retry")) |entry| {
            switch (std.meta.stringToEnum(std.meta.FieldEnum(RetryPolicy), entry.key) orelse
                return d.unknownField(entry, "retry")) {
                .max_attempts => {
                    const v = try d.positiveU64(entry.node, "max_attempts", 100);
                    policy.max_attempts = @intCast(v);
                    saw_max_attempts = true;
                },
                .backoff_ms => {
                    policy.backoff_ms = try d.nonNegativeU64(entry.node, "backoff_ms", 3_600_000);
                },
                .max_backoff_ms => {
                    if (entry.node.value != .null) {
                        policy.max_backoff_ms = try d.nonNegativeU64(entry.node, "max_backoff_ms", 3_600_000);
                    }
                },
            }
        }
        if (!saw_max_attempts) {
            return d.fail("line {d}: retry requires max_attempts", .{source.line});
        }
        if (policy.max_backoff_ms) |cap| {
            if (cap < policy.backoff_ms) {
                return d.fail("line {d}: max_backoff_ms must be >= backoff_ms", .{source.line});
            }
        }
        return policy;
    }

    fn errorPolicy(d: Decoder, source: *const yaml.Node) Error!ErrorPolicy {
        if (source.data == .scalar) {
            if (std.mem.eql(u8, source.data.scalar, "fail")) return .fail;
            if (std.mem.eql(u8, source.data.scalar, "fallback")) {
                return d.fail("line {d}: on_error \"fallback\" requires a mapping with a \"fallback\" value", .{source.line});
            }
            return d.fail("line {d}: on_error must be \"fail\" or a mapping with policy \"fail\" or \"fallback\"", .{source.line});
        }
        if (source.data != .mapping) {
            return d.fail("line {d}: on_error must be \"fail\" or a mapping", .{source.line});
        }

        const Field = enum { policy, fallback };
        const PolicyKind = enum { fail, fallback };
        var policy: ?PolicyKind = null;
        var fallback_val: ?[]const u8 = null;

        const entries = source.data.mapping;
        for (entries, 0..) |entry, idx| {
            for (entries[0..idx]) |prev| {
                if (std.mem.eql(u8, prev.key, entry.key)) {
                    return d.fail("line {d}: duplicate field \"{s}\" in on_error", .{ entry.line, entry.key });
                }
            }
            switch (std.meta.stringToEnum(Field, entry.key) orelse
                return d.unknownField(entry, "on_error")) {
                .policy => {
                    const p_str = try d.string(entry.node, "on_error.policy");
                    policy = std.meta.stringToEnum(PolicyKind, p_str) orelse
                        return d.fail("line {d}: on_error.policy must be \"fail\" or \"fallback\"", .{entry.node.line});
                },
                .fallback => {
                    if (entry.node.value == .null) {
                        return d.fail("line {d}: on_error.fallback must be non-null", .{entry.node.line});
                    }
                    fallback_val = if (entry.node.data == .scalar)
                        entry.node.data.scalar
                    else
                        try std.json.Stringify.valueAlloc(d.arena, entry.node.value, .{});
                },
            }
        }

        const resolved_policy: PolicyKind = policy orelse if (fallback_val != null)
            .fallback
        else
            return d.fail("line {d}: on_error mapping requires \"policy\" or \"fallback\"", .{source.line});

        return switch (resolved_policy) {
            .fail => {
                if (fallback_val != null) {
                    return d.fail("line {d}: on_error with policy \"fail\" cannot specify \"fallback\"", .{source.line});
                }
                return .fail;
            },
            .fallback => .{
                .fallback = fallback_val orelse
                    return d.fail("line {d}: on_error with policy \"fallback\" requires \"fallback\"", .{source.line}),
            },
        };
    }

    fn tokenBudget(d: Decoder, source: *const yaml.Node) Error!TokenBudget {
        const entries = try d.mapping(source, "budget");
        var b: TokenBudget = .{};
        for (entries, 0..) |entry, idx| {
            for (entries[0..idx]) |prev| {
                if (std.mem.eql(u8, prev.key, entry.key)) {
                    return d.fail("line {d}: duplicate field \"{s}\" in budget", .{ entry.line, entry.key });
                }
            }
            switch (std.meta.stringToEnum(std.meta.FieldEnum(TokenBudget), entry.key) orelse
                return d.unknownField(entry, "budget")) {
                .max_input_tokens => b.max_input_tokens = try d.positiveBudgetInt(entry.node, "budget.max_input_tokens"),
                .max_output_tokens => b.max_output_tokens = try d.positiveBudgetInt(entry.node, "budget.max_output_tokens"),
                .max_total_tokens => b.max_total_tokens = try d.positiveBudgetInt(entry.node, "budget.max_total_tokens"),
                .max_duration_ms => b.max_duration_ms = try d.positiveU64(entry.node, "budget.max_duration_ms", 86_400_000),
            }
        }
        if (b.max_input_tokens == null and b.max_output_tokens == null and b.max_total_tokens == null and b.max_duration_ms == null) {
            return d.fail(
                "line {d}: budget must specify at least one of max_input_tokens, max_output_tokens, max_total_tokens, or max_duration_ms",
                .{source.line},
            );
        }
        if (b.max_total_tokens) |tot| {
            if (b.max_input_tokens) |in_max| {
                if (tot < in_max) {
                    return d.fail(
                        "line {d}: budget.max_total_tokens ({d}) must be >= max_input_tokens ({d})",
                        .{ source.line, tot, in_max },
                    );
                }
            }
            if (b.max_output_tokens) |out_max| {
                if (tot < out_max) {
                    return d.fail(
                        "line {d}: budget.max_total_tokens ({d}) must be >= max_output_tokens ({d})",
                        .{ source.line, tot, out_max },
                    );
                }
            }
        }
        return b;
    }

    fn positiveBudgetInt(d: Decoder, source: *const yaml.Node, what: []const u8) Error!u64 {
        if (source.value != .integer or source.value.integer <= 0) {
            return d.fail("line {d}: {s} must be a positive integer", .{ source.line, what });
        }
        return @intCast(source.value.integer);
    }
};

fn isValidInputName(name: []const u8) bool {
    if (name.len == 0) return false;
    for (name) |c| {
        if (std.ascii.isWhitespace(c) or c == '.' or c == '{' or c == '}') return false;
    }
    return true;
}

const testing = std.testing;

test "parses a workflow" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var diag: []const u8 = "";
    const wf = try parse(arena.allocator(),
        \\name: demo
        \\nodes:
        \\  - {id: a, type: shell, timeout_ms: 5000, retry: {max_attempts: 3, backoff_ms: 50, max_backoff_ms: 200}, with: {command: 'true'}}
        \\  - {id: 007, type: shell, depends_on: [a], with: }
    , &diag);
    try testing.expectEqualStrings("demo", wf.name);
    try testing.expectEqual(2, wf.nodes.len);
    try testing.expectEqual(5000, wf.nodes[0].timeout_ms.?);
    try testing.expectEqual(3, wf.nodes[0].retry.max_attempts);
    try testing.expectEqual(50, wf.nodes[0].retry.backoff_ms);
    try testing.expectEqual(200, wf.nodes[0].retry.max_backoff_ms.?);
    try testing.expectEqualStrings("true", wf.nodes[0].with.get("command").?.string);
    try testing.expectEqualStrings("007", wf.nodes[1].id);
    try testing.expectEqual(null, wf.nodes[1].timeout_ms);
    try testing.expectEqual(1, wf.nodes[1].retry.max_attempts);
    try testing.expectEqualStrings("a", wf.nodes[1].depends_on[0]);
    try testing.expectEqual(0, wf.nodes[1].with.count());
}

test "parses typed inputs, defaults, when predicates, and join policies" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: []const u8 = "";

    const wf = try parse(a,
        \\name: parameterized-router
        \\inputs:
        \\  query:
        \\    type: string
        \\    description: "Prompt topic"
        \\  limit:
        \\    type: integer
        \\    default: 5
        \\  verbose:
        \\    type: boolean
        \\    default: false
        \\  meta:
        \\    type: json
        \\    default:
        \\      tier: fast
        \\nodes:
        \\  - id: classify
        \\    type: template
        \\    with:
        \\      template: "{{inputs.query}}"
        \\  - id: fast_path
        \\    type: template
        \\    depends_on: [classify]
        \\    when:
        \\      input: meta
        \\      pointer: /tier
        \\      in: [fast, turbo]
        \\    with:
        \\      template: "fast"
        \\  - id: deep_path
        \\    type: template
        \\    depends_on: [classify]
        \\    when:
        \\      node: classify
        \\      contains: "deep"
        \\    with:
        \\      template: "deep"
        \\  - id: merge
        \\    type: coalesce
        \\    depends_on: [fast_path, deep_path]
        \\    join: any
    , &diag);

    try testing.expectEqual(4, wf.inputs.len);
    try testing.expect(wf.inputs[0].required);
    try testing.expect(!wf.inputs[1].required);
    try testing.expectEqualStrings("5", wf.inputs[1].default.?);
    try testing.expectEqualStrings("false", wf.inputs[2].default.?);
    try testing.expectEqualStrings("{\"tier\":\"fast\"}", wf.inputs[3].default.?);

    try testing.expectEqual(.any, wf.nodes[3].join);
    try testing.expectEqualStrings("/tier", wf.nodes[1].when.?.pointer.?);
    try testing.expectEqual(2, wf.nodes[1].when.?.op.in.len);

    var provided: std.json.ObjectMap = .empty;
    try parseCliInput(a, wf.inputs, "query", "deep research", &provided, &diag);
    try parseCliInput(a, wf.inputs, "limit", "12", &provided, &diag);

    const resolved = try resolveInputsJson(a, wf.inputs, provided, &diag);
    try testing.expectEqual(4, resolved.len);
    try testing.expectEqualStrings("limit", resolved[0].node);
    try testing.expectEqualStrings("12", resolved[0].output);
    try testing.expectEqualStrings("meta", resolved[1].node);
    try testing.expectEqualStrings("{\"tier\":\"fast\"}", resolved[1].output);
    try testing.expectEqualStrings("query", resolved[2].node);
    try testing.expectEqualStrings("deep research", resolved[2].output);
    try testing.expectEqualStrings("verbose", resolved[3].node);
    try testing.expectEqualStrings("false", resolved[3].output);

    // Missing required `query` fails upfront.
    const empty_map: std.json.ObjectMap = .empty;
    try testing.expectError(error.InvalidWorkflow, resolveInputsJson(a, wf.inputs, empty_map, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "missing required workflow input \"query\"") != null);

    // Unknown CLI input fails upfront.
    try testing.expectError(error.InvalidWorkflow, parseCliInput(a, wf.inputs, "typo", "1", &provided, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "unknown workflow input \"typo\"") != null);

    // Type mismatch on CLI integer input fails upfront.
    try testing.expectError(error.InvalidWorkflow, parseCliInput(a, wf.inputs, "limit", "not_int", &provided, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "must be an integer") != null);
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
        .{ .source = "name: x\nnodes: [{id: a, type: shell, timeout_ms: 0}]", .want = "timeout_ms must be an integer between 1" },
        .{ .source = "name: x\nnodes: [{id: a, type: shell, timeout_ms: fast}]", .want = "timeout_ms must be an integer" },
        .{ .source = "name: x\nnodes: [{id: a, type: shell, retry: {backoff_ms: 10}}]", .want = "retry requires max_attempts" },
        .{ .source = "name: x\nnodes: [{id: a, type: shell, retry: {max_attempts: 0}}]", .want = "max_attempts must be an integer between 1" },
        .{ .source = "name: x\nnodes: [{id: a, type: shell, retry: {max_attempts: 2, jitter: true}}]", .want = "unknown field \"jitter\" in retry" },
        .{ .source = "name: x\nnodes: [{id: a, type: shell, retry: {max_attempts: 3, backoff_ms: 100, max_backoff_ms: 50}}]", .want = "max_backoff_ms must be >= backoff_ms" },
        .{ .source = "name: x\ninputs: {a: {type: string}}\nnodes: [{id: a, type: shell}]", .want = "collides with node id" },
        .{ .source = "name: x\ninputs: {k: {type: float64}}\nnodes: [{id: a, type: shell}]", .want = "type must be string, integer, number, boolean, or json" },
        .{ .source = "name: x\ninputs: {k: {type: integer, default: nope}}\nnodes: [{id: a, type: shell}]", .want = "invalid default" },
        .{ .source = "name: x\ninputs: {k: {extra: 1}}\nnodes: [{id: a, type: shell}]", .want = "unknown field \"extra\" in input" },
        .{ .source = "name: x\nnodes: [{id: a, type: shell, join: some}]", .want = "join must be \"all\" or \"any\"" },
        .{ .source = "name: x\nnodes: [{id: a, type: shell, when: {equals: y}}]", .want = "when requires either \"node\" or \"input\"" },
        .{ .source = "name: x\nnodes: [{id: a, type: shell, when: {node: b, input: c, equals: y}}]", .want = "cannot specify both \"node\" and \"input\"" },
        .{ .source = "name: x\nnodes: [{id: a, type: shell, when: {node: b}}]", .want = "when requires an operator" },
        .{ .source = "name: x\nnodes: [{id: a, type: shell, when: {node: b, equals: x, contains: y}}]", .want = "only one operator" },
        .{ .source = "name: x\nnodes: [{id: a, type: shell, when: {node: b, pointer: bad, equals: x}}]", .want = "RFC 6901 JSON pointer" },
        .{ .source = "name: x\nnodes: [{id: a, type: shell, cache: maybe}]", .want = "cache must be a boolean" },
        .{ .source = "name: x\noutputs: {ans: {pointer: /x}}\nnodes: [{id: a, type: shell}]", .want = "requires \"node\"" },
        .{ .source = "name: x\noutputs: {ans: {node: a, pointer: bad}}\nnodes: [{id: a, type: shell}]", .want = "RFC 6901 JSON pointer" },
        .{ .source = "name: x\noutputs: {ans: {node: a, extra: 1}}\nnodes: [{id: a, type: shell}]", .want = "unknown field \"extra\" in output" },
        .{ .source = "name: x\noutputs: {ans: {node: a, optional: 1}}\nnodes: [{id: a, type: shell}]", .want = "optional must be a boolean" },
        .{ .source = "name: x\nnodes: [{id: a, type: shell, when: {input: q, gt: nope}}]", .want = "when.gt must be a finite number" },
        .{ .source = "name: x\nnodes: [{id: a, type: shell, when: {input: q, gte: 1, lte: 2}}]", .want = "when must specify only one operator" },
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

test "parses declared outputs and cache policy and checks output node cross-references" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: []const u8 = "";

    const wf = try parse(a,
        \\name: outputs-and-cache
        \\outputs:
        \\  raw_answer: final
        \\  structured:
        \\    node: final
        \\    pointer: /payload/answer
        \\    default: fallback
        \\    optional: true
        \\    description: Extracted answer
        \\  meta:
        \\    node: final
        \\    default:
        \\      ok: true
        \\nodes:
        \\  - id: step1
        \\    type: template
        \\    cache: true
        \\    with:
        \\      template: hello
        \\  - id: final
        \\    type: template
        \\    depends_on: [step1]
        \\    with:
        \\      template: "{{step1}}"
    , &diag);

    try testing.expect(wf.nodes[0].cache);
    try testing.expect(!wf.nodes[1].cache);
    try testing.expectEqual(3, wf.outputs.len);
    try testing.expectEqualStrings("raw_answer", wf.outputs[0].name);
    try testing.expectEqualStrings("final", wf.outputs[0].node);
    try testing.expectEqual(null, wf.outputs[0].pointer);

    try testing.expectEqualStrings("structured", wf.outputs[1].name);
    try testing.expectEqualStrings("final", wf.outputs[1].node);
    try testing.expectEqualStrings("/payload/answer", wf.outputs[1].pointer.?);
    try testing.expectEqualStrings("fallback", wf.outputs[1].default.?);
    try testing.expect(wf.outputs[1].optional);
    try testing.expectEqualStrings("Extracted answer", wf.outputs[1].description);

    try testing.expectEqualStrings("{\"ok\":true}", wf.outputs[2].default.?);
    try validateOutputCrossRefs(a, wf, &diag);

    const bad_wf = try parse(a,
        \\name: bad-output-ref
        \\outputs:
        \\  missing: ghost_node
        \\nodes:
        \\  - id: step1
        \\    type: template
    , &diag);
    try testing.expectError(error.InvalidWorkflow, validateOutputCrossRefs(a, bad_wf, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "references unknown node \"ghost_node\"") != null);
}

test "parses workflow budget and rejects empty, non-positive, unknown, and impossible token limits" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: []const u8 = "";

    const wf = try parse(a,
        \\name: budgeted
        \\budget:
        \\  max_input_tokens: 400
        \\  max_output_tokens: 200
        \\  max_total_tokens: 600
        \\nodes:
        \\  - id: a
        \\    type: llm
    , &diag);
    try testing.expect(wf.budget != null);
    try testing.expectEqual(@as(u64, 400), wf.budget.?.max_input_tokens.?);
    try testing.expectEqual(@as(u64, 200), wf.budget.?.max_output_tokens.?);
    try testing.expectEqual(@as(u64, 600), wf.budget.?.max_total_tokens.?);

    const partial = try parse(a,
        \\name: partial-budget
        \\budget:
        \\  max_total_tokens: 1000
        \\nodes:
        \\  - id: a
        \\    type: llm
    , &diag);
    const json_str = try std.json.Stringify.valueAlloc(a, partial.budget.?, .{});
    try testing.expectEqualStrings("{\"max_total_tokens\":1000}", json_str);

    // Empty budget mapping
    try testing.expectError(error.InvalidWorkflow, parse(a,
        \\name: empty-budget
        \\budget: {}
        \\nodes:
        \\  - id: a
        \\    type: llm
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "budget must specify at least one") != null);

    // Null budget value
    try testing.expectError(error.InvalidWorkflow, parse(a,
        \\name: null-budget
        \\budget:
        \\nodes:
        \\  - id: a
        \\    type: llm
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "budget must specify at least one") != null);

    // Non-positive budget limit
    try testing.expectError(error.InvalidWorkflow, parse(a,
        \\name: zero-budget
        \\budget:
        \\  max_total_tokens: 0
        \\nodes:
        \\  - id: a
        \\    type: llm
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "budget.max_total_tokens must be a positive integer") != null);

    // Impossible total < max_input_tokens
    try testing.expectError(error.InvalidWorkflow, parse(a,
        \\name: impossible-budget
        \\budget:
        \\  max_input_tokens: 500
        \\  max_total_tokens: 300
        \\nodes:
        \\  - id: a
        \\    type: llm
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "budget.max_total_tokens (300) must be >= max_input_tokens (500)") != null);

    // Unknown field in budget
    try testing.expectError(error.InvalidWorkflow, parse(a,
        \\name: unknown-budget-field
        \\budget:
        \\  max_cost_usd: 1
        \\nodes:
        \\  - id: a
        \\    type: llm
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "unknown field \"max_cost_usd\" in budget") != null);
}

test "parses and validates starts_with, ends_with, is_empty, on_error fallback, and budget.max_duration_ms" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: []const u8 = "";

    const wf = try parse(a,
        \\name: resilient-phase-q
        \\budget:
        \\  max_total_tokens: 4000
        \\  max_duration_ms: 15000
        \\inputs:
        \\  prefix_check: { type: string, default: "ERR:" }
        \\nodes:
        \\  - id: primary
        \\    type: http
        \\    on_error:
        \\      policy: fallback
        \\      fallback:
        \\        items: []
        \\        degraded: true
        \\  - id: secondary
        \\    type: llm
        \\    depends_on: [primary]
        \\    on_error:
        \\      policy: fallback
        \\      fallback: "offline-reply"
        \\    when:
        \\      node: primary
        \\      pointer: /items
        \\      is_empty: true
        \\  - id: check_prefix
        \\    type: template
        \\    depends_on: [secondary]
        \\    on_error: fail
        \\    when:
        \\      node: secondary
        \\      starts_with: "offline"
        \\  - id: check_suffix
        \\    type: template
        \\    depends_on: [secondary]
        \\    when:
        \\      node: secondary
        \\      ends_with: "reply"
    , &diag);

    try testing.expectEqual(@as(u64, 15000), wf.budget.?.max_duration_ms.?);
    try testing.expectEqual(@as(u64, 4000), wf.budget.?.max_total_tokens.?);
    const budget_json = try std.json.Stringify.valueAlloc(a, wf.budget.?, .{});
    try testing.expect(std.mem.indexOf(u8, budget_json, "\"max_duration_ms\":15000") != null);

    switch (wf.nodes[0].on_error) {
        .fail => return error.TestUnexpectedResult,
        .fallback => |fb| {
            const parsed_fb = try std.json.parseFromSliceLeaky(std.json.Value, a, fb, .{});
            try testing.expect(parsed_fb.object.get("degraded").?.bool);
            try testing.expectEqual(@as(usize, 0), parsed_fb.object.get("items").?.array.items.len);
        },
    }
    switch (wf.nodes[1].on_error) {
        .fail => return error.TestUnexpectedResult,
        .fallback => |fb| try testing.expectEqualStrings("offline-reply", fb),
    }
    try testing.expect(wf.nodes[2].on_error == .fail);
    try testing.expectEqual(true, wf.nodes[1].when.?.op.is_empty);
    try testing.expectEqualStrings("offline", wf.nodes[2].when.?.op.starts_with);
    try testing.expectEqualStrings("reply", wf.nodes[3].when.?.op.ends_with);

    // max_duration_ms-only budget is valid
    const dur_only = try parse(a,
        \\name: dur-only
        \\budget:
        \\  max_duration_ms: 500
        \\nodes:
        \\  - id: a
        \\    type: template
    , &diag);
    try testing.expectEqual(@as(u64, 500), dur_only.budget.?.max_duration_ms.?);

    // Reject max_duration_ms > 86_400_000
    try testing.expectError(error.InvalidWorkflow, parse(a,
        \\name: dur-too-high
        \\budget:
        \\  max_duration_ms: 90000000
        \\nodes:
        \\  - id: a
        \\    type: template
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "86400000") != null);

    // Reject is_empty non-boolean
    try testing.expectError(error.InvalidWorkflow, parse(a,
        \\nodes:
        \\  - id: a
        \\    type: template
        \\  - id: b
        \\    type: template
        \\    depends_on: [a]
        \\    when:
        \\      node: a
        \\      is_empty: "yes"
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "when.is_empty must be a boolean") != null);

    // Reject on_error: policy: fallback without fallback field
    try testing.expectError(error.InvalidWorkflow, parse(a,
        \\nodes:
        \\  - id: a
        \\    type: http
        \\    on_error:
        \\      policy: fallback
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "requires \"fallback\"") != null);

    // Reject on_error: policy: fail with fallback field
    try testing.expectError(error.InvalidWorkflow, parse(a,
        \\nodes:
        \\  - id: a
        \\    type: http
        \\    on_error:
        \\      policy: fail
        \\      fallback: "nope"
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "cannot specify \"fallback\"") != null);
}
