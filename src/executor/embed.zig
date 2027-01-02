//! Computes vector embeddings via OpenAI-compatible `/v1/embeddings` endpoints
//! with upfront validation, environment-only secrets, optional IEEE-754 L2
//! normalization, and token usage accounting.

const std = @import("std");
const Executor = @import("../Executor.zig");
const http_transport = @import("../http_transport.zig");
const template = @import("template.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

pub const Provider = enum { openai };
pub const OutputFormat = enum { vector, object };

pub const executor: Executor = .{ .vtable = &default_vtable };

/// Binds a custom `*const http_transport.Transport` (used by offline unit tests).
pub fn custom(transport: *const http_transport.Transport) Executor {
    return .{ .ptr = transport, .vtable = &custom_vtable };
}

const default_vtable: Executor.VTable = .{
    .validate = validateVTable,
    .validateReferences = validateReferencesVTable,
    .execute = executeSystem,
};

const custom_vtable: Executor.VTable = .{
    .validate = validateVTable,
    .validateReferences = validateReferencesVTable,
    .execute = executeCustom,
};

pub fn validateConfig(arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    for (with.keys()) |key| {
        if (std.mem.eql(u8, key, "api_key")) {
            return "embed: \"api_key\" is forbidden in workflows; use \"api_key_env\" with an environment variable";
        }
        const known = std.mem.eql(u8, key, "provider") or
            std.mem.eql(u8, key, "model") or
            std.mem.eql(u8, key, "input") or
            std.mem.eql(u8, key, "endpoint") or
            std.mem.eql(u8, key, "api_key_env") or
            std.mem.eql(u8, key, "dimensions") or
            std.mem.eql(u8, key, "normalize") or
            std.mem.eql(u8, key, "output_format");
        if (!known) return try std.fmt.allocPrint(arena, "embed: unknown option \"{s}\"", .{key});
    }

    if (with.get("provider")) |p| {
        if (p != .string or std.meta.stringToEnum(Provider, p.string) == null) {
            return "embed: \"provider\" must be \"openai\"";
        }
    }

    const model = with.get("model") orelse return "embed: \"model\" is required";
    if (model != .string or std.mem.trim(u8, model.string, &std.ascii.whitespace).len == 0) {
        return "embed: \"model\" must be a non-empty string";
    }

    const inp = with.get("input") orelse return "embed: \"input\" is required";
    if (inp != .string or std.mem.trim(u8, inp.string, &std.ascii.whitespace).len == 0) {
        return "embed: \"input\" must be a non-empty string";
    }
    if (try validateTemplate(arena, inp.string)) |problem| return problem;

    if (with.get("endpoint")) |ep| {
        if (ep != .string or (!std.mem.startsWith(u8, ep.string, "http://") and !std.mem.startsWith(u8, ep.string, "https://"))) {
            return "embed: \"endpoint\" must start with \"http://\" or \"https://\"";
        }
    }

    if (with.get("api_key_env")) |env| {
        if (env != .string) return "embed: \"api_key_env\" must be a string";
    }

    if (with.get("dimensions")) |dims| {
        if (dims != .integer or dims.integer <= 0) {
            return "embed: \"dimensions\" must be a positive integer";
        }
    }

    if (with.get("normalize")) |norm| {
        if (norm != .bool) return "embed: \"normalize\" must be a boolean";
    }

    if (with.get("output_format")) |fmt| {
        if (fmt != .string or std.meta.stringToEnum(OutputFormat, fmt.string) == null) {
            return "embed: \"output_format\" must be \"vector\" or \"object\"";
        }
    }

    return null;
}

fn validateTemplate(arena: Allocator, text: []const u8) Allocator.Error!?[]const u8 {
    var m: std.json.ObjectMap = .empty;
    try m.put(arena, "template", .{ .string = text });
    return template.validateConfig(arena, m);
}

/// Checks upfront that the placeholders in this node's options can be resolved.
pub fn validateConfigReferences(arena: Allocator, with: std.json.ObjectMap, refs: Executor.References) Allocator.Error!?[]const u8 {
    return template.validateOptionReferences(arena, with, &.{"input"}, refs);
}

fn validateReferencesVTable(_: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap, refs: Executor.References) Allocator.Error!?[]const u8 {
    return validateConfigReferences(arena, with, refs);
}

fn validateVTable(_: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    return validateConfig(arena, with);
}

fn executeSystem(_: ?*const anyopaque, arena: Allocator, io: Io, request: Executor.Request) Executor.ExecuteError!Executor.Outcome {
    return runWith(http_transport.system, arena, io, request);
}

fn executeCustom(ptr: ?*const anyopaque, arena: Allocator, io: Io, request: Executor.Request) Executor.ExecuteError!Executor.Outcome {
    const t: *const http_transport.Transport = @ptrCast(@alignCast(ptr.?));
    return runWith(t.*, arena, io, request);
}

fn runWith(
    transport: http_transport.Transport,
    arena: Allocator,
    io: Io,
    request: Executor.Request,
) Executor.ExecuteError!Executor.Outcome {
    const model = request.with.get("model").?.string;
    const raw_input = request.with.get("input").?.string;
    const rendered = try template.renderText(arena, raw_input, request.inputs, request.workflow_inputs);
    if (rendered.failure) |msg| return .{ .failure = msg };

    const custom_ep = request.with.get("endpoint");
    const endpoint = if (custom_ep) |ep| ep.string else "https://api.openai.com/v1/embeddings";
    const normalize = if (request.with.get("normalize")) |n| n.bool else false;
    const out_fmt: OutputFormat = if (request.with.get("output_format")) |f|
        std.meta.stringToEnum(OutputFormat, f.string).?
    else
        .vector;

    var headers: std.ArrayList(http_transport.Header) = .empty;
    try headers.append(arena, .{ .name = "content-type", .value = "application/json" });

    if (request.with.get("api_key_env")) |env_val| {
        if (env_val.string.len > 0) {
            const key = transport.getenv(env_val.string) orelse {
                return .{
                    .failure = try std.fmt.allocPrint(arena, "environment variable \"{s}\" is not set", .{env_val.string}),
                };
            };
            try headers.append(arena, .{
                .name = "authorization",
                .value = try std.fmt.allocPrint(arena, "Bearer {s}", .{key}),
            });
        }
    } else if (custom_ep == null) {
        const key = transport.getenv("OPENAI_API_KEY") orelse {
            return .{ .failure = "environment variable \"OPENAI_API_KEY\" is not set" };
        };
        try headers.append(arena, .{
            .name = "authorization",
            .value = try std.fmt.allocPrint(arena, "Bearer {s}", .{key}),
        });
    } else if (transport.getenv("OPENAI_API_KEY")) |key| {
        try headers.append(arena, .{
            .name = "authorization",
            .value = try std.fmt.allocPrint(arena, "Bearer {s}", .{key}),
        });
    }

    var body_obj: std.json.ObjectMap = .empty;
    try body_obj.put(arena, "model", .{ .string = model });
    try body_obj.put(arena, "input", .{ .string = rendered.output });
    try body_obj.put(arena, "encoding_format", .{ .string = "float" });
    if (request.with.get("dimensions")) |dims| {
        try body_obj.put(arena, "dimensions", .{ .integer = dims.integer });
    }
    const payload = try std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = body_obj }, .{});

    var diag: []const u8 = "";
    const resp = transport.fetch(arena, io, .{
        .method = .POST,
        .url = endpoint,
        .headers = headers.items,
        .body = payload,
        .max_bytes = 8 * 1024 * 1024,
    }, &diag) catch |err| switch (err) {
        error.Canceled, error.OutOfMemory => |e| return e,
        error.TransportFailed => return .{ .failure = diag, .usage = .{ .model = model } },
    };

    if (resp.status < 200 or resp.status >= 300) {
        const snippet = std.mem.trim(u8, resp.body[0..@min(resp.body.len, 256)], &std.ascii.whitespace);
        return .{
            .failure = if (snippet.len > 0)
                try std.fmt.allocPrint(arena, "Embed HTTP {d}: {s}", .{ resp.status, snippet })
            else
                try std.fmt.allocPrint(arena, "Embed HTTP {d}", .{resp.status}),
            .usage = .{ .model = model },
        };
    }

    return parseEmbeddingResponse(arena, model, resp.body, normalize, out_fmt);
}

fn parseEmbeddingResponse(
    arena: Allocator,
    default_model: []const u8,
    body: []const u8,
    normalize: bool,
    out_fmt: OutputFormat,
) Allocator.Error!Executor.Outcome {
    const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, body, .{}) catch {
        return .{ .failure = "embed: response is not valid JSON", .usage = .{ .model = default_model } };
    };
    if (parsed != .object) {
        return .{ .failure = "embed: response root must be a JSON object", .usage = .{ .model = default_model } };
    }
    const root = parsed.object;

    const resp_model: []const u8 = if (root.get("model")) |m|
        (if (m == .string and m.string.len > 0) m.string else default_model)
    else
        default_model;

    var input_tokens: u64 = 0;
    if (root.get("usage")) |u| {
        if (u == .object) {
            if (u.object.get("prompt_tokens")) |pt| {
                if (pt == .integer and pt.integer >= 0) input_tokens = @intCast(pt.integer);
            } else if (u.object.get("total_tokens")) |tt| {
                if (tt == .integer and tt.integer >= 0) input_tokens = @intCast(tt.integer);
            }
        }
    }
    const usage: Executor.Usage = .{
        .model = resp_model,
        .input_tokens = input_tokens,
    };

    const data_val = root.get("data") orelse {
        return .{ .failure = "embed: response missing \"data\" array", .usage = usage };
    };
    if (data_val != .array or data_val.array.items.len == 0) {
        return .{ .failure = "embed: response \"data\" array is empty", .usage = usage };
    }
    const first = data_val.array.items[0];
    if (first != .object) {
        return .{ .failure = "embed: response \"data[0]\" must be an object", .usage = usage };
    }
    const emb_val = first.object.get("embedding") orelse {
        return .{ .failure = "embed: response \"data[0]\" missing \"embedding\" array", .usage = usage };
    };
    if (emb_val != .array or emb_val.array.items.len == 0) {
        return .{ .failure = "embed: \"embedding\" must be a non-empty array of numbers", .usage = usage };
    }

    const vec = try arena.alloc(f64, emb_val.array.items.len);
    for (emb_val.array.items, vec) |item, *dst| {
        const num: f64 = switch (item) {
            .float => |f| f,
            .integer => |i| @floatFromInt(i),
            .number_string => |s| std.fmt.parseFloat(f64, s) catch {
                return .{ .failure = "embed: \"embedding\" contains non-numeric entry", .usage = usage };
            },
            else => return .{ .failure = "embed: \"embedding\" contains non-numeric entry", .usage = usage },
        };
        if (!std.math.isFinite(num)) {
            return .{ .failure = "embed: \"embedding\" contains non-finite value", .usage = usage };
        }
        dst.* = num;
    }

    if (normalize) {
        var sum_sq: f64 = 0.0;
        for (vec) |x| sum_sq += x * x;
        const norm = @sqrt(sum_sq);
        if (!std.math.isFinite(norm) or norm <= 0.0) {
            return .{
                .failure = "embed: cannot L2-normalize zero-norm embedding vector",
                .usage = usage,
            };
        }
        for (vec) |*x| x.* /= norm;
    }

    const output = switch (out_fmt) {
        .vector => try std.json.Stringify.valueAlloc(arena, vec, .{}),
        .object => blk: {
            const OutObj = struct {
                model: []const u8,
                dimensions: usize,
                embedding: []const f64,
            };
            break :blk try std.json.Stringify.valueAlloc(arena, OutObj{
                .model = resp_model,
                .dimensions = vec.len,
                .embedding = vec,
            }, .{});
        },
    };

    return .{
        .output = output,
        .usage = usage,
    };
}

const testing = std.testing;

test "embed validates config, forbids inline api_key, normalizes vectors, and tracks tokens" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Forbid inline api_key
    var leak_cfg: std.json.ObjectMap = .empty;
    try leak_cfg.put(a, "model", .{ .string = "text-embedding-3-small" });
    try leak_cfg.put(a, "input", .{ .string = "hello" });
    try leak_cfg.put(a, "api_key", .{ .string = "sk-secret" });
    const leak_err = (try validateConfig(a, leak_cfg)).?;
    try testing.expect(std.mem.indexOf(u8, leak_err, "api_key") != null);

    // Reject unknown option
    var unk_cfg: std.json.ObjectMap = .empty;
    try unk_cfg.put(a, "model", .{ .string = "text-embedding-3-small" });
    try unk_cfg.put(a, "input", .{ .string = "hello" });
    try unk_cfg.put(a, "extra", .{ .bool = true });
    try testing.expect((try validateConfig(a, unk_cfg)) != null);

    const MockState = struct {
        last_auth: []const u8 = "",
        last_body: []const u8 = "",
        resp_body: []const u8 =
            \\{"model":"text-embedding-3-small","data":[{"embedding":[3.0,4.0]}],"usage":{"prompt_tokens":12,"total_tokens":12}}
        ,
        status: u16 = 200,

        fn fetchFn(ptr: ?*const anyopaque, alloc: Allocator, _: Io, req: http_transport.Request, _: *[]const u8) http_transport.Error!http_transport.Response {
            const self: *@This() = @ptrCast(@alignCast(@constCast(ptr.?)));
            for (req.headers) |h| {
                if (std.ascii.eqlIgnoreCase(h.name, "authorization")) {
                    self.last_auth = try alloc.dupe(u8, h.value);
                }
            }
            if (req.body) |b| self.last_body = try alloc.dupe(u8, b);
            return .{ .status = self.status, .body = self.resp_body };
        }

        fn getenvFn(_: ?*const anyopaque, name: []const u8) ?[]const u8 {
            return if (std.mem.eql(u8, name, "EMBED_KEY")) "emb_tok_99" else null;
        }
    };

    var state: MockState = .{};
    const transport: http_transport.Transport = .{
        .ptr = &state,
        .fetchFn = MockState.fetchFn,
        .getenvFn = MockState.getenvFn,
    };
    const exec = custom(&transport);

    var with: std.json.ObjectMap = .empty;
    try with.put(a, "model", .{ .string = "text-embedding-3-small" });
    try with.put(a, "input", .{ .string = "{{inputs.topic}}: {{doc}}" });
    try with.put(a, "api_key_env", .{ .string = "EMBED_KEY" });
    try with.put(a, "dimensions", .{ .integer = 2 });
    try with.put(a, "normalize", .{ .bool = true });
    try testing.expectEqual(null, try exec.validate(a, with));

    const res = try exec.execute(a, testing.io, .{
        .node_id = "vec",
        .with = with,
        .inputs = &.{.{ .node = "doc", .output = "zig 0.16" }},
        .workflow_inputs = &.{.{ .node = "topic", .output = "systems" }},
    });
    try testing.expectEqual(null, res.failure);
    try testing.expectEqualStrings("Bearer emb_tok_99", state.last_auth);
    try testing.expect(std.mem.indexOf(u8, state.last_body, "\"input\":\"systems: zig 0.16\"") != null);
    try testing.expect(std.mem.indexOf(u8, state.last_body, "\"dimensions\":2") != null);
    try testing.expectEqualStrings("text-embedding-3-small", res.usage.model);
    try testing.expectEqual(@as(u64, 12), res.usage.input_tokens);

    // [3.0, 4.0] L2-normalized -> [0.6, 0.8]
    const parsed_vec = try std.json.parseFromSliceLeaky([]const f64, a, res.output, .{});
    try testing.expectEqual(@as(usize, 2), parsed_vec.len);
    try testing.expectApproxEqAbs(@as(f64, 0.6), parsed_vec[0], 1e-9);
    try testing.expectApproxEqAbs(@as(f64, 0.8), parsed_vec[1], 1e-9);

    // Object output format
    try with.put(a, "output_format", .{ .string = "object" });
    const obj_res = try exec.execute(a, testing.io, .{
        .node_id = "vec",
        .with = with,
        .inputs = &.{.{ .node = "doc", .output = "zig 0.16" }},
        .workflow_inputs = &.{.{ .node = "topic", .output = "systems" }},
    });
    try testing.expectEqual(null, obj_res.failure);
    try testing.expect(std.mem.indexOf(u8, obj_res.output, "\"dimensions\":2") != null);

    // Zero-norm vector fails deterministically when normalize: true
    state.resp_body =
        \\{"model":"text-embedding-3-small","data":[{"embedding":[0.0,0.0]}]}
    ;
    const zero_res = try exec.execute(a, testing.io, .{
        .node_id = "vec",
        .with = with,
        .inputs = &.{.{ .node = "doc", .output = "zig 0.16" }},
        .workflow_inputs = &.{.{ .node = "topic", .output = "systems" }},
    });
    try testing.expect(zero_res.failure != null);
    try testing.expect(std.mem.indexOf(u8, zero_res.failure.?, "zero-norm") != null);
}
