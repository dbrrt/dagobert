//! Calls OpenAI-compatible or Anthropic LLM endpoints with strict validation,
//! environment-only API keys, token usage reporting, and SSE streaming parsing.

const std = @import("std");
const Executor = @import("../Executor.zig");
const http_transport = @import("../http_transport.zig");
const template = @import("template.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

pub const Provider = enum { openai, anthropic };

pub const executor: Executor = .{ .vtable = &default_vtable };

pub fn custom(transport: *const http_transport.Transport) Executor {
    return .{ .ptr = transport, .vtable = &custom_vtable };
}

const default_vtable: Executor.VTable = .{
    .validate = validateVTable,
    .execute = executeSystem,
};

const custom_vtable: Executor.VTable = .{
    .validate = validateVTable,
    .execute = executeCustom,
};

pub fn validateConfig(arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    for (with.keys()) |key| {
        if (std.mem.eql(u8, key, "api_key")) {
            return "llm: \"api_key\" is forbidden in workflows; use \"api_key_env\" with an environment variable";
        }
        const known = std.mem.eql(u8, key, "provider") or
            std.mem.eql(u8, key, "model") or
            std.mem.eql(u8, key, "prompt") or
            std.mem.eql(u8, key, "system") or
            std.mem.eql(u8, key, "endpoint") or
            std.mem.eql(u8, key, "api_key_env") or
            std.mem.eql(u8, key, "temperature") or
            std.mem.eql(u8, key, "max_tokens") or
            std.mem.eql(u8, key, "stream");
        if (!known) return try std.fmt.allocPrint(arena, "llm: unknown option \"{s}\"", .{key});
    }

    if (with.get("provider")) |p| {
        if (p != .string or std.meta.stringToEnum(Provider, p.string) == null) {
            return "llm: \"provider\" must be \"openai\" or \"anthropic\"";
        }
    }
    const model = with.get("model") orelse return "llm: \"model\" is required";
    if (model != .string or std.mem.trim(u8, model.string, &std.ascii.whitespace).len == 0) {
        return "llm: \"model\" must be a non-empty string";
    }
    const prompt = with.get("prompt") orelse return "llm: \"prompt\" is required";
    if (prompt != .string or std.mem.trim(u8, prompt.string, &std.ascii.whitespace).len == 0) {
        return "llm: \"prompt\" must be a non-empty string";
    }
    if (try validateTemplate(arena, prompt.string)) |problem| return problem;

    if (with.get("system")) |sys| {
        if (sys != .string) return "llm: \"system\" must be a string";
        if (try validateTemplate(arena, sys.string)) |problem| return problem;
    }
    if (with.get("endpoint")) |ep| {
        if (ep != .string or (!std.mem.startsWith(u8, ep.string, "http://") and !std.mem.startsWith(u8, ep.string, "https://"))) {
            return "llm: \"endpoint\" must start with \"http://\" or \"https://\"";
        }
    }
    if (with.get("api_key_env")) |env| {
        if (env != .string) return "llm: \"api_key_env\" must be a string";
    }
    if (with.get("temperature")) |t| {
        const val: f64 = switch (t) {
            .float => |f| f,
            .integer => |i| @floatFromInt(i),
            else => return "llm: \"temperature\" must be a number",
        };
        if (val < 0.0 or val > 2.0) return "llm: \"temperature\" must be between 0.0 and 2.0";
    }
    if (with.get("max_tokens")) |mt| {
        if (mt != .integer or mt.integer <= 0) return "llm: \"max_tokens\" must be a positive integer";
    }
    if (with.get("stream")) |s| {
        if (s != .bool) return "llm: \"stream\" must be a boolean";
    }
    return null;
}

fn validateTemplate(arena: Allocator, text: []const u8) Allocator.Error!?[]const u8 {
    var m: std.json.ObjectMap = .empty;
    try m.put(arena, "template", .{ .string = text });
    return template.validateConfig(arena, m);
}

fn renderTemplate(arena: Allocator, text: []const u8, inputs: []const Executor.Input) Allocator.Error!Executor.Outcome {
    var m: std.json.ObjectMap = .empty;
    try m.put(arena, "template", .{ .string = text });
    return template.eval(arena, .{ .node_id = "llm", .with = m, .inputs = inputs });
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
    const provider: Provider = if (request.with.get("provider")) |p|
        std.meta.stringToEnum(Provider, p.string).?
    else
        .openai;
    const model = request.with.get("model").?.string;
    const stream = (if (request.with.get("stream")) |s| s.bool else false) or (request.on_chunk != null);

    const prompt_res = try renderTemplate(arena, request.with.get("prompt").?.string, request.inputs);
    if (prompt_res.failure) |msg| return .{ .failure = msg };

    const system_text: ?[]const u8 = if (request.with.get("system")) |sys| sys: {
        const res = try renderTemplate(arena, sys.string, request.inputs);
        if (res.failure) |msg| return .{ .failure = msg };
        break :sys res.output;
    } else null;

    const endpoint = if (request.with.get("endpoint")) |ep|
        ep.string
    else switch (provider) {
        .openai => "https://api.openai.com/v1/chat/completions",
        .anthropic => "https://api.anthropic.com/v1/messages",
    };

    const env_name = if (request.with.get("api_key_env")) |e|
        e.string
    else switch (provider) {
        .openai => "OPENAI_API_KEY",
        .anthropic => "ANTHROPIC_API_KEY",
    };

    var headers: std.ArrayList(http_transport.Header) = .empty;
    try headers.append(arena, .{ .name = "content-type", .value = "application/json" });
    if (env_name.len > 0) {
        const key = transport.getenv(env_name) orelse {
            return .{ .failure = try std.fmt.allocPrint(arena, "environment variable \"{s}\" is not set", .{env_name}) };
        };
        switch (provider) {
            .openai => try headers.append(arena, .{
                .name = "authorization",
                .value = try std.fmt.allocPrint(arena, "Bearer {s}", .{key}),
            }),
            .anthropic => {
                try headers.append(arena, .{ .name = "x-api-key", .value = key });
                try headers.append(arena, .{ .name = "anthropic-version", .value = "2023-06-01" });
            },
        }
    } else if (provider == .anthropic) {
        try headers.append(arena, .{ .name = "anthropic-version", .value = "2023-06-01" });
    }

    const payload = try buildRequestJson(arena, provider, model, system_text, prompt_res.output, request.with, stream);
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
                try std.fmt.allocPrint(arena, "LLM HTTP {d}: {s}", .{ resp.status, snippet })
            else
                try std.fmt.allocPrint(arena, "LLM HTTP {d}", .{resp.status}),
            .usage = .{ .model = model },
        };
    }

    return parseProviderResponse(arena, provider, model, resp.body, request.on_chunk);
}

fn buildRequestJson(
    arena: Allocator,
    provider: Provider,
    model: []const u8,
    system_text: ?[]const u8,
    prompt_text: []const u8,
    with: std.json.ObjectMap,
    stream: bool,
) Allocator.Error![]const u8 {
    var root: std.json.ObjectMap = .empty;
    try root.put(arena, "model", .{ .string = model });

    var messages: std.json.Array = .init(arena);
    switch (provider) {
        .openai => {
            if (system_text) |sys| {
                if (sys.len > 0) {
                    var msg: std.json.ObjectMap = .empty;
                    try msg.put(arena, "role", .{ .string = "system" });
                    try msg.put(arena, "content", .{ .string = sys });
                    try messages.append(.{ .object = msg });
                }
            }
            var user: std.json.ObjectMap = .empty;
            try user.put(arena, "role", .{ .string = "user" });
            try user.put(arena, "content", .{ .string = prompt_text });
            try messages.append(.{ .object = user });
            try root.put(arena, "messages", .{ .array = messages });
            if (with.get("max_tokens")) |mt| try root.put(arena, "max_tokens", mt);
            if (stream) {
                try root.put(arena, "stream", .{ .bool = true });
                var stream_opts: std.json.ObjectMap = .empty;
                try stream_opts.put(arena, "include_usage", .{ .bool = true });
                try root.put(arena, "stream_options", .{ .object = stream_opts });
            }
        },
        .anthropic => {
            if (system_text) |sys| {
                if (sys.len > 0) try root.put(arena, "system", .{ .string = sys });
            }
            var user: std.json.ObjectMap = .empty;
            try user.put(arena, "role", .{ .string = "user" });
            try user.put(arena, "content", .{ .string = prompt_text });
            try messages.append(.{ .object = user });
            try root.put(arena, "messages", .{ .array = messages });
            try root.put(arena, "max_tokens", with.get("max_tokens") orelse .{ .integer = 1024 });
            if (stream) try root.put(arena, "stream", .{ .bool = true });
        },
    }
    if (with.get("temperature")) |t| try root.put(arena, "temperature", t);
    return std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = root }, .{});
}

fn parseProviderResponse(
    arena: Allocator,
    provider: Provider,
    default_model: []const u8,
    body: []const u8,
    on_chunk: ?Executor.ChunkSink,
) Allocator.Error!Executor.Outcome {
    const trimmed = std.mem.trimStart(u8, body, &std.ascii.whitespace);
    if (std.mem.startsWith(u8, trimmed, "data:") or std.mem.startsWith(u8, trimmed, "event:")) {
        return parseSseResponse(arena, provider, default_model, trimmed, on_chunk);
    }

    const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, trimmed, .{}) catch {
        return .{ .failure = "LLM returned invalid JSON", .usage = .{ .model = default_model } };
    };
    if (parsed != .object) {
        return .{ .failure = "LLM response must be a JSON object", .usage = .{ .model = default_model } };
    }
    const obj = parsed.object;
    const usage = extractUsage(obj, default_model);

    const text = switch (provider) {
        .openai => extractOpenAiText(obj),
        .anthropic => try extractAnthropicText(arena, obj),
    } orelse return .{
        .failure = "LLM response missing assistant content",
        .usage = usage,
    };

    if (on_chunk) |sink| sink.emit(text);
    return .{ .output = text, .usage = usage };
}

fn parseSseResponse(
    arena: Allocator,
    provider: Provider,
    default_model: []const u8,
    body: []const u8,
    on_chunk: ?Executor.ChunkSink,
) Allocator.Error!Executor.Outcome {
    var out: std.ArrayList(u8) = .empty;
    var usage: Executor.Usage = .{ .model = default_model };

    var lines = std.mem.splitScalar(u8, body, '\n');
    while (lines.next()) |raw_line| {
        const line = std.mem.trim(u8, raw_line, &std.ascii.whitespace);
        if (!std.mem.startsWith(u8, line, "data:")) continue;
        const payload = std.mem.trim(u8, line["data:".len..], &std.ascii.whitespace);
        if (payload.len == 0 or std.mem.eql(u8, payload, "[DONE]")) continue;

        const ev = std.json.parseFromSliceLeaky(std.json.Value, arena, payload, .{}) catch continue;
        if (ev != .object) continue;
        const obj = ev.object;

        if (obj.get("model")) |m| if (m == .string and m.string.len > 0) {
            usage.model = m.string;
        };
        const ev_usage = extractUsage(obj, usage.model);
        if (ev_usage.input_tokens) |n| usage.input_tokens = n;
        if (ev_usage.output_tokens) |n| usage.output_tokens = n;
        if (obj.get("message")) |msg| if (msg == .object) {
            if (msg.object.get("model")) |m| if (m == .string and m.string.len > 0) {
                usage.model = m.string;
            };
            const mu = extractUsage(msg.object, usage.model);
            if (mu.input_tokens) |n| usage.input_tokens = n;
            if (mu.output_tokens) |n| usage.output_tokens = n;
        };

        const delta: ?[]const u8 = switch (provider) {
            .openai => extractOpenAiDelta(obj),
            .anthropic => extractAnthropicDelta(obj),
        };
        if (delta) |d| {
            if (d.len > 0) {
                try out.appendSlice(arena, d);
                if (on_chunk) |sink| sink.emit(d);
            }
        }
    }

    return .{ .output = out.items, .usage = usage };
}

fn extractUsage(obj: std.json.ObjectMap, fallback_model: []const u8) Executor.Usage {
    var usage: Executor.Usage = .{ .model = fallback_model };
    if (obj.get("model")) |m| {
        if (m == .string and m.string.len > 0) usage.model = m.string;
    }
    if (obj.get("usage")) |u| {
        if (u == .object) {
            if (u.object.get("prompt_tokens")) |pt| {
                if (pt == .integer and pt.integer >= 0) usage.input_tokens = @intCast(pt.integer);
            } else if (u.object.get("input_tokens")) |it| {
                if (it == .integer and it.integer >= 0) usage.input_tokens = @intCast(it.integer);
            }
            if (u.object.get("completion_tokens")) |ct| {
                if (ct == .integer and ct.integer >= 0) usage.output_tokens = @intCast(ct.integer);
            } else if (u.object.get("output_tokens")) |ot| {
                if (ot == .integer and ot.integer >= 0) usage.output_tokens = @intCast(ot.integer);
            }
        }
    }
    return usage;
}

fn extractOpenAiText(obj: std.json.ObjectMap) ?[]const u8 {
    const choices = obj.get("choices") orelse return null;
    if (choices != .array or choices.array.items.len == 0) return null;
    const first = choices.array.items[0];
    if (first != .object) return null;
    const msg = first.object.get("message") orelse return null;
    if (msg != .object) return null;
    const content = msg.object.get("content") orelse return null;
    return if (content == .string) content.string else null;
}

fn extractOpenAiDelta(obj: std.json.ObjectMap) ?[]const u8 {
    const choices = obj.get("choices") orelse return null;
    if (choices != .array or choices.array.items.len == 0) return null;
    const first = choices.array.items[0];
    if (first != .object) return null;
    const delta = first.object.get("delta") orelse return null;
    if (delta != .object) return null;
    const content = delta.object.get("content") orelse return null;
    return if (content == .string) content.string else null;
}

fn extractAnthropicText(arena: Allocator, obj: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    const content = obj.get("content") orelse return null;
    if (content != .array or content.array.items.len == 0) return null;
    var buf: std.ArrayList(u8) = .empty;
    var found = false;
    for (content.array.items) |block| {
        if (block != .object) continue;
        if (block.object.get("text")) |t| {
            if (t == .string) {
                found = true;
                try buf.appendSlice(arena, t.string);
            }
        }
    }
    return if (found) buf.items else null;
}

fn extractAnthropicDelta(obj: std.json.ObjectMap) ?[]const u8 {
    const delta = obj.get("delta") orelse return null;
    if (delta != .object) return null;
    const text = delta.object.get("text") orelse return null;
    return if (text == .string) text.string else null;
}

const testing = std.testing;

test "handles OpenAI JSON and SSE streaming responses with token usage and chunk sink" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const Mock = struct {
        sse: bool = false,

        fn fetchFn(ptr: ?*const anyopaque, _: Allocator, _: Io, _: http_transport.Request, _: *[]const u8) http_transport.Error!http_transport.Response {
            const self: *const @This() = @ptrCast(@alignCast(ptr.?));
            if (self.sse) {
                return .{
                    .status = 200,
                    .body =
                    \\data: {"model":"gpt-4o-mini","choices":[{"delta":{"content":"Hel"}}]}
                    \\
                    \\data: {"model":"gpt-4o-mini","choices":[{"delta":{"content":"lo!"}}],"usage":{"prompt_tokens":11,"completion_tokens":4}}
                    \\
                    \\data: [DONE]
                    ,
                };
            }
            return .{
                .status = 200,
                .body =
                \\{"model":"gpt-4o-mini","choices":[{"message":{"role":"assistant","content":"Summary: ok"}}],"usage":{"prompt_tokens":20,"completion_tokens":8}}
                ,
            };
        }

        fn getenvFn(_: ?*const anyopaque, name: []const u8) ?[]const u8 {
            return if (std.mem.eql(u8, name, "OPENAI_API_KEY")) "sk-test" else null;
        }
    };

    var mock: Mock = .{};
    const transport: http_transport.Transport = .{ .ptr = &mock, .fetchFn = Mock.fetchFn, .getenvFn = Mock.getenvFn };
    const exec = custom(&transport);

    var with: std.json.ObjectMap = .empty;
    try with.put(a, "model", .{ .string = "gpt-4o-mini" });
    try with.put(a, "system", .{ .string = "You are concise." });
    try with.put(a, "prompt", .{ .string = "Summarize: {{doc}}" });
    try testing.expectEqual(null, try exec.validate(a, with));

    const non_stream = try exec.execute(a, testing.io, .{
        .node_id = "sum",
        .with = with,
        .inputs = &.{.{ .node = "doc", .output = "hello world" }},
    });
    try testing.expectEqual(null, non_stream.failure);
    try testing.expectEqualStrings("Summary: ok", non_stream.output);
    try testing.expectEqualStrings("gpt-4o-mini", non_stream.usage.model);
    try testing.expectEqual(20, non_stream.usage.input_tokens.?);
    try testing.expectEqual(8, non_stream.usage.output_tokens.?);

    // Streaming SSE with ChunkSink.
    mock.sse = true;
    const Collector = struct {
        chunks: usize = 0,
        joined: std.ArrayList(u8) = .empty,
        alloc: Allocator,

        fn onChunk(ptr: ?*anyopaque, delta: []const u8) void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.chunks += 1;
            self.joined.appendSlice(self.alloc, delta) catch {};
        }
    };
    var collector: Collector = .{ .alloc = a };
    const streamed = try exec.execute(a, testing.io, .{
        .node_id = "sum",
        .with = with,
        .inputs = &.{.{ .node = "doc", .output = "hello world" }},
        .on_chunk = .{ .ptr = &collector, .writeFn = Collector.onChunk },
    });
    try testing.expectEqual(null, streamed.failure);
    try testing.expectEqualStrings("Hello!", streamed.output);
    try testing.expectEqual(2, collector.chunks);
    try testing.expectEqualStrings("Hello!", collector.joined.items);
    try testing.expectEqual(11, streamed.usage.input_tokens.?);
    try testing.expectEqual(4, streamed.usage.output_tokens.?);
}

test "supports Anthropic responses and forbids inline api_key in workflow" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var bad: std.json.ObjectMap = .empty;
    try bad.put(a, "model", .{ .string = "claude-3-7-sonnet" });
    try bad.put(a, "prompt", .{ .string = "hi" });
    try bad.put(a, "api_key", .{ .string = "sk-ant-leak" });
    try testing.expect(std.mem.indexOf(u8, (try validateConfig(a, bad)).?, "forbidden") != null);

    const Mock = struct {
        fn fetchFn(_: ?*const anyopaque, _: Allocator, _: Io, _: http_transport.Request, _: *[]const u8) http_transport.Error!http_transport.Response {
            return .{
                .status = 200,
                .body =
                \\{"model":"claude-3-7-sonnet","content":[{"type":"text","text":"Bonjour"}],"usage":{"input_tokens":9,"output_tokens":3}}
                ,
            };
        }
        fn getenvFn(_: ?*const anyopaque, name: []const u8) ?[]const u8 {
            return if (std.mem.eql(u8, name, "ANTHROPIC_API_KEY")) "ant-test" else null;
        }
    };
    const transport: http_transport.Transport = .{ .fetchFn = Mock.fetchFn, .getenvFn = Mock.getenvFn };
    const exec = custom(&transport);

    var with: std.json.ObjectMap = .empty;
    try with.put(a, "provider", .{ .string = "anthropic" });
    try with.put(a, "model", .{ .string = "claude-3-7-sonnet" });
    try with.put(a, "prompt", .{ .string = "Say hello" });
    const res = try exec.execute(a, testing.io, .{ .node_id = "c", .with = with });
    try testing.expectEqual(null, res.failure);
    try testing.expectEqualStrings("Bonjour", res.output);
    try testing.expectEqual(9, res.usage.input_tokens.?);
    try testing.expectEqual(3, res.usage.output_tokens.?);
}
