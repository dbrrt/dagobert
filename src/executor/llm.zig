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
            std.mem.eql(u8, key, "stream") or
            std.mem.eql(u8, key, "response_format") or
            std.mem.eql(u8, key, "tools") or
            std.mem.eql(u8, key, "tool_choice");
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
    if (with.get("response_format")) |rf| {
        if (with.contains("tools")) {
            return "llm: \"tools\" cannot be combined with \"response_format\"";
        }
        if (try validateResponseFormat(arena, rf)) |problem| return problem;
    }
    if (try validateToolsAndChoice(arena, with.get("tools"), with.get("tool_choice"))) |problem| {
        return problem;
    }
    return null;
}

fn validateToolsAndChoice(
    arena: Allocator,
    tools_opt: ?std.json.Value,
    choice_opt: ?std.json.Value,
) Allocator.Error!?[]const u8 {
    if (tools_opt) |tools_val| {
        if (tools_val != .array or tools_val.array.items.len == 0) {
            return "llm: \"tools\" must be a non-empty list";
        }
        for (tools_val.array.items, 0..) |item, idx| {
            if (item != .object) return "llm: each entry in \"tools\" must be a mapping";
            const obj = item.object;
            for (obj.keys()) |key| {
                const ok = std.mem.eql(u8, key, "name") or
                    std.mem.eql(u8, key, "description") or
                    std.mem.eql(u8, key, "parameters");
                if (!ok) return try std.fmt.allocPrint(arena, "llm: unknown tool field \"{s}\"", .{key});
            }
            const name_val = obj.get("name") orelse return "llm: tool \"name\" is required";
            if (name_val != .string or name_val.string.len == 0) {
                return "llm: tool \"name\" must be a non-empty string";
            }
            for (name_val.string) |ch| {
                const valid = std.ascii.isAlphanumeric(ch) or ch == '_' or ch == '-';
                if (!valid) {
                    return try std.fmt.allocPrint(
                        arena,
                        "llm: tool name \"{s}\" may only contain ASCII letters, digits, '_', or '-'",
                        .{name_val.string},
                    );
                }
            }
            for (tools_val.array.items[0..idx]) |prev| {
                if (std.mem.eql(u8, prev.object.get("name").?.string, name_val.string)) {
                    return try std.fmt.allocPrint(arena, "llm: duplicate tool name \"{s}\"", .{name_val.string});
                }
            }
            if (obj.get("description")) |desc| {
                if (desc != .string) return "llm: tool \"description\" must be a string";
            }
            const params_val = obj.get("parameters") orelse return try std.fmt.allocPrint(
                arena,
                "llm: tool \"{s}\" requires \"parameters\" schema mapping",
                .{name_val.string},
            );
            if (params_val != .object) return "llm: tool \"parameters\" must be a mapping";
            if (params_val.object.get("type")) |pt| {
                if (pt != .string or !std.mem.eql(u8, pt.string, "object")) {
                    return "llm: tool \"parameters.type\" must be \"object\"";
                }
            }
            if (params_val.object.get("required")) |sreq| {
                if (validateRequiredList(sreq)) |problem| return problem;
            }
            if (params_val.object.get("properties")) |props| {
                if (props != .object) return "llm: tool \"parameters.properties\" must be a mapping";
                for (props.object.values()) |pval| {
                    if (pval != .object) return "llm: each tool parameter property must be a mapping";
                    if (pval.object.get("type")) |pt| {
                        if (pt != .string or !isSupportedJsonType(pt.string)) {
                            return "llm: tool parameter \"type\" must be string, number, integer, boolean, array, or object";
                        }
                    }
                }
            }
        }
    }

    if (choice_opt) |tc_val| {
        if (tc_val != .string or tc_val.string.len == 0) {
            return "llm: \"tool_choice\" must be \"auto\", \"none\", \"required\", or a declared tool name";
        }
        const tc = tc_val.string;
        const is_keyword = std.mem.eql(u8, tc, "auto") or
            std.mem.eql(u8, tc, "none") or
            std.mem.eql(u8, tc, "required");
        if (tools_opt == null) {
            if (!std.mem.eql(u8, tc, "none")) {
                return "llm: \"tool_choice\" requires \"tools\" to be configured";
            }
        } else if (!is_keyword) {
            var found = false;
            for (tools_opt.?.array.items) |item| {
                if (std.mem.eql(u8, item.object.get("name").?.string, tc)) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                return try std.fmt.allocPrint(
                    arena,
                    "llm: \"tool_choice\" references undeclared tool \"{s}\"",
                    .{tc},
                );
            }
        }
    }
    return null;
}

pub const ResponseFormatKind = enum { text, json_object, json_schema };

fn validateResponseFormat(arena: Allocator, rf_val: std.json.Value) Allocator.Error!?[]const u8 {
    if (rf_val != .object) return "llm: \"response_format\" must be a mapping";
    const rf = rf_val.object;
    for (rf.keys()) |key| {
        const ok = std.mem.eql(u8, key, "type") or
            std.mem.eql(u8, key, "name") or
            std.mem.eql(u8, key, "required") or
            std.mem.eql(u8, key, "schema");
        if (!ok) return try std.fmt.allocPrint(arena, "llm: unknown response_format field \"{s}\"", .{key});
    }

    const kind_val = rf.get("type") orelse return "llm: \"response_format.type\" is required";
    if (kind_val != .string) return "llm: \"response_format.type\" must be \"text\", \"json_object\", or \"json_schema\"";
    const kind = std.meta.stringToEnum(ResponseFormatKind, kind_val.string) orelse {
        return "llm: \"response_format.type\" must be \"text\", \"json_object\", or \"json_schema\"";
    };

    if (rf.get("name")) |n| {
        if (n != .string or std.mem.trim(u8, n.string, &std.ascii.whitespace).len == 0) {
            return "llm: \"response_format.name\" must be a non-empty string";
        }
    }

    if (rf.get("required")) |req| {
        if (kind == .text) return "llm: \"response_format.required\" is not allowed when type is \"text\"";
        if (validateRequiredList(req)) |problem| return problem;
    }

    if (rf.get("schema")) |schema_val| {
        if (kind != .json_schema) return "llm: \"response_format.schema\" requires type \"json_schema\"";
        if (schema_val != .object) return "llm: \"response_format.schema\" must be a mapping";
        if (schema_val.object.get("required")) |sreq| {
            if (validateRequiredList(sreq)) |problem| return problem;
        }
        if (schema_val.object.get("properties")) |props| {
            if (props != .object) return "llm: \"response_format.schema.properties\" must be a mapping";
            for (props.object.values()) |pval| {
                if (pval != .object) return "llm: each schema property must be a mapping";
                if (pval.object.get("type")) |pt| {
                    if (pt != .string or !isSupportedJsonType(pt.string)) {
                        return "llm: schema property \"type\" must be string, number, integer, boolean, array, or object";
                    }
                }
            }
        }
    }
    return null;
}

fn validateRequiredList(val: std.json.Value) ?[]const u8 {
    if (val != .array) return "llm: \"required\" in response_format must be a list of non-empty strings";
    for (val.array.items) |item| {
        if (item != .string or item.string.len == 0) {
            return "llm: \"required\" in response_format must contain non-empty strings";
        }
    }
    return null;
}

fn isSupportedJsonType(t: []const u8) bool {
    return std.mem.eql(u8, t, "string") or
        std.mem.eql(u8, t, "number") or
        std.mem.eql(u8, t, "integer") or
        std.mem.eql(u8, t, "boolean") or
        std.mem.eql(u8, t, "array") or
        std.mem.eql(u8, t, "object");
}

fn validateTemplate(arena: Allocator, text: []const u8) Allocator.Error!?[]const u8 {
    var m: std.json.ObjectMap = .empty;
    try m.put(arena, "template", .{ .string = text });
    return template.validateConfig(arena, m);
}

fn renderTemplate(
    arena: Allocator,
    text: []const u8,
    inputs: []const Executor.Input,
    workflow_inputs: []const Executor.Input,
) Allocator.Error!Executor.Outcome {
    return template.renderText(arena, text, inputs, workflow_inputs);
}

/// Checks upfront that the placeholders in this node's options can be resolved.
pub fn validateConfigReferences(arena: Allocator, with: std.json.ObjectMap, refs: Executor.References) Allocator.Error!?[]const u8 {
    return template.validateOptionReferences(arena, with, &.{ "prompt", "system" }, refs);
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
    const provider: Provider = if (request.with.get("provider")) |p|
        std.meta.stringToEnum(Provider, p.string).?
    else
        .openai;
    const model = request.with.get("model").?.string;
    const stream = (if (request.with.get("stream")) |s| s.bool else false) or (request.on_chunk != null);

    const prompt_res = try renderTemplate(arena, request.with.get("prompt").?.string, request.inputs, request.workflow_inputs);
    if (prompt_res.failure) |msg| return .{ .failure = msg };

    const system_text: ?[]const u8 = if (request.with.get("system")) |sys| sys: {
        const res = try renderTemplate(arena, sys.string, request.inputs, request.workflow_inputs);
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

    const has_tools = request.with.contains("tools");
    const raw_outcome = try parseProviderResponse(arena, provider, model, resp.body, has_tools, request.on_chunk);
    if (raw_outcome.failure != null) return raw_outcome;

    if (request.with.get("response_format")) |rf_val| {
        if (try verifyStructuredOutput(arena, rf_val.object, raw_outcome.output)) |problem| {
            return .{
                .output = raw_outcome.output,
                .failure = problem,
                .usage = raw_outcome.usage,
            };
        }
    }
    if (has_tools or request.with.contains("tool_choice")) {
        if (try verifyToolCallsOutput(arena, request.with.get("tools"), request.with.get("tool_choice"), raw_outcome.output)) |problem| {
            return .{
                .output = raw_outcome.output,
                .failure = problem,
                .usage = raw_outcome.usage,
            };
        }
    }
    return raw_outcome;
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
            if (with.get("response_format")) |rf_val| {
                try root.put(arena, "response_format", .{ .object = try encodeOpenAiResponseFormat(arena, rf_val.object) });
            }
            if (with.get("tools")) |tools_val| {
                try root.put(arena, "tools", .{ .array = try encodeOpenAiTools(arena, tools_val.array.items) });
            }
            if (with.get("tool_choice")) |tc_val| {
                try root.put(arena, "tool_choice", try encodeOpenAiToolChoice(arena, tc_val.string));
            }
            if (stream) {
                try root.put(arena, "stream", .{ .bool = true });
                var stream_opts: std.json.ObjectMap = .empty;
                try stream_opts.put(arena, "include_usage", .{ .bool = true });
                try root.put(arena, "stream_options", .{ .object = stream_opts });
            }
        },
        .anthropic => {
            const effective_sys = try buildAnthropicSystemPrompt(arena, system_text, with.get("response_format"));
            if (effective_sys) |sys| {
                if (sys.len > 0) try root.put(arena, "system", .{ .string = sys });
            }
            var user: std.json.ObjectMap = .empty;
            try user.put(arena, "role", .{ .string = "user" });
            try user.put(arena, "content", .{ .string = prompt_text });
            try messages.append(.{ .object = user });
            try root.put(arena, "messages", .{ .array = messages });
            try root.put(arena, "max_tokens", with.get("max_tokens") orelse .{ .integer = 1024 });
            if (with.get("tools")) |tools_val| {
                const tc_str = if (with.get("tool_choice")) |tc| tc.string else "auto";
                if (!std.mem.eql(u8, tc_str, "none")) {
                    try root.put(arena, "tools", .{ .array = try encodeAnthropicTools(arena, tools_val.array.items) });
                    if (with.get("tool_choice")) |tc| {
                        try root.put(arena, "tool_choice", try encodeAnthropicToolChoice(arena, tc.string));
                    }
                }
            }
            if (stream) try root.put(arena, "stream", .{ .bool = true });
        },
    }
    if (with.get("temperature")) |t| try root.put(arena, "temperature", t);
    return std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = root }, .{});
}

fn encodeOpenAiTools(arena: Allocator, items: []const std.json.Value) Allocator.Error!std.json.Array {
    var arr: std.json.Array = .init(arena);
    for (items) |item| {
        const spec = item.object;
        var fn_obj: std.json.ObjectMap = .empty;
        try fn_obj.put(arena, "name", spec.get("name").?);
        if (spec.get("description")) |desc| try fn_obj.put(arena, "description", desc);
        try fn_obj.put(arena, "parameters", spec.get("parameters").?);

        var wrapper: std.json.ObjectMap = .empty;
        try wrapper.put(arena, "type", .{ .string = "function" });
        try wrapper.put(arena, "function", .{ .object = fn_obj });
        try arr.append(.{ .object = wrapper });
    }
    return arr;
}

fn encodeOpenAiToolChoice(arena: Allocator, tc: []const u8) Allocator.Error!std.json.Value {
    if (std.mem.eql(u8, tc, "auto") or std.mem.eql(u8, tc, "none") or std.mem.eql(u8, tc, "required")) {
        return .{ .string = tc };
    }
    var fn_obj: std.json.ObjectMap = .empty;
    try fn_obj.put(arena, "name", .{ .string = tc });
    var wrapper: std.json.ObjectMap = .empty;
    try wrapper.put(arena, "type", .{ .string = "function" });
    try wrapper.put(arena, "function", .{ .object = fn_obj });
    return .{ .object = wrapper };
}

fn encodeAnthropicTools(arena: Allocator, items: []const std.json.Value) Allocator.Error!std.json.Array {
    var arr: std.json.Array = .init(arena);
    for (items) |item| {
        const spec = item.object;
        var obj: std.json.ObjectMap = .empty;
        try obj.put(arena, "name", spec.get("name").?);
        if (spec.get("description")) |desc| try obj.put(arena, "description", desc);
        try obj.put(arena, "input_schema", spec.get("parameters").?);
        try arr.append(.{ .object = obj });
    }
    return arr;
}

fn encodeAnthropicToolChoice(arena: Allocator, tc: []const u8) Allocator.Error!std.json.Value {
    var obj: std.json.ObjectMap = .empty;
    if (std.mem.eql(u8, tc, "auto")) {
        try obj.put(arena, "type", .{ .string = "auto" });
    } else if (std.mem.eql(u8, tc, "required")) {
        try obj.put(arena, "type", .{ .string = "any" });
    } else {
        try obj.put(arena, "type", .{ .string = "tool" });
        try obj.put(arena, "name", .{ .string = tc });
    }
    return .{ .object = obj };
}

fn encodeOpenAiResponseFormat(arena: Allocator, rf: std.json.ObjectMap) Allocator.Error!std.json.ObjectMap {
    const kind = std.meta.stringToEnum(ResponseFormatKind, rf.get("type").?.string).?;
    var out: std.json.ObjectMap = .empty;
    switch (kind) {
        .text => try out.put(arena, "type", .{ .string = "text" }),
        .json_object => try out.put(arena, "type", .{ .string = "json_object" }),
        .json_schema => {
            try out.put(arena, "type", .{ .string = "json_schema" });
            var js: std.json.ObjectMap = .empty;
            const name = if (rf.get("name")) |n| n.string else "response";
            try js.put(arena, "name", .{ .string = name });
            try js.put(arena, "strict", .{ .bool = true });
            if (rf.get("schema")) |s| {
                try js.put(arena, "schema", s);
            } else {
                var synth: std.json.ObjectMap = .empty;
                try synth.put(arena, "type", .{ .string = "object" });
                if (rf.get("required")) |req| try synth.put(arena, "required", req);
                try js.put(arena, "schema", .{ .object = synth });
            }
            try out.put(arena, "json_schema", .{ .object = js });
        },
    }
    return out;
}

fn buildAnthropicSystemPrompt(
    arena: Allocator,
    base: ?[]const u8,
    rf_val: ?std.json.Value,
) Allocator.Error!?[]const u8 {
    const rfv = rf_val orelse return base;
    const rf = rfv.object;
    const kind = std.meta.stringToEnum(ResponseFormatKind, rf.get("type").?.string).?;
    if (kind == .text) return base;

    var buf: std.ArrayList(u8) = .empty;
    if (base) |b| {
        if (b.len > 0) {
            try buf.appendSlice(arena, b);
            try buf.appendSlice(arena, "\n\n");
        }
    }
    try buf.appendSlice(arena, "Respond ONLY with a raw, valid JSON object (no markdown fences).");
    if (rf.get("required")) |req| {
        if (req.array.items.len > 0) {
            try buf.appendSlice(arena, " Required top-level keys: ");
            for (req.array.items, 0..) |item, i| {
                if (i > 0) try buf.appendSlice(arena, ", ");
                try buf.appendSlice(arena, item.string);
            }
            try buf.append(arena, '.');
        }
    }
    return buf.items;
}

fn verifyStructuredOutput(
    arena: Allocator,
    rf: std.json.ObjectMap,
    output: []const u8,
) Allocator.Error!?[]const u8 {
    const kind = std.meta.stringToEnum(ResponseFormatKind, rf.get("type").?.string).?;
    if (kind == .text) return null;

    const trimmed = std.mem.trim(u8, output, &std.ascii.whitespace);
    const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, trimmed, .{}) catch {
        return "llm response_format violation: output is not valid JSON";
    };
    if (parsed != .object) {
        return "llm response_format violation: output must be a JSON object";
    }
    const obj = parsed.object;

    if (rf.get("required")) |req| {
        for (req.array.items) |item| {
            if (!obj.contains(item.string)) {
                return try std.fmt.allocPrint(
                    arena,
                    "llm response_format violation: missing required key \"{s}\"",
                    .{item.string},
                );
            }
        }
    }

    if (rf.get("schema")) |schema_val| {
        const schema = schema_val.object;
        if (schema.get("required")) |sreq| {
            for (sreq.array.items) |item| {
                if (!obj.contains(item.string)) {
                    return try std.fmt.allocPrint(
                        arena,
                        "llm response_format violation: missing required key \"{s}\"",
                        .{item.string},
                    );
                }
            }
        }
        if (schema.get("properties")) |props_val| {
            for (props_val.object.keys()) |prop_name| {
                const val = obj.get(prop_name) orelse continue;
                const prop_spec = props_val.object.get(prop_name).?.object;
                const expected_type = (prop_spec.get("type") orelse continue).string;
                if (!matchesJsonType(val, expected_type)) {
                    return try std.fmt.allocPrint(
                        arena,
                        "llm response_format violation: key \"{s}\" must have type \"{s}\"",
                        .{ prop_name, expected_type },
                    );
                }
            }
        }
    }
    return null;
}

fn matchesJsonType(val: std.json.Value, expected: []const u8) bool {
    if (std.mem.eql(u8, expected, "string")) return val == .string;
    if (std.mem.eql(u8, expected, "integer")) return val == .integer;
    if (std.mem.eql(u8, expected, "number")) return val == .integer or val == .float or val == .number_string;
    if (std.mem.eql(u8, expected, "boolean")) return val == .bool;
    if (std.mem.eql(u8, expected, "array")) return val == .array;
    if (std.mem.eql(u8, expected, "object")) return val == .object;
    return true;
}

pub const ToolCall = struct {
    id: []const u8,
    name: []const u8,
    arguments: std.json.Value,
};

const PartialToolCall = struct {
    index: usize,
    id: []const u8 = "",
    name: std.ArrayList(u8) = .empty,
    args_buf: std.ArrayList(u8) = .empty,
    initial_input: ?std.json.Value = null,
};

fn formatCanonicalToolOutput(
    arena: Allocator,
    text: []const u8,
    tool_calls: []const ToolCall,
) Allocator.Error![]const u8 {
    const Envelope = struct {
        text: []const u8,
        tool_calls: []const ToolCall,
    };
    return std.json.Stringify.valueAlloc(arena, Envelope{
        .text = text,
        .tool_calls = tool_calls,
    }, .{});
}

fn verifyToolCallsOutput(
    arena: Allocator,
    tools_opt: ?std.json.Value,
    choice_opt: ?std.json.Value,
    output: []const u8,
) Allocator.Error!?[]const u8 {
    const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, output, .{}) catch {
        return "llm tool output violation: output is not valid JSON";
    };
    if (parsed != .object) return "llm tool output violation: output must be a JSON object";
    const tc_val = parsed.object.get("tool_calls") orelse return "llm tool output violation: missing \"tool_calls\"";
    if (tc_val != .array) return "llm tool output violation: \"tool_calls\" must be an array";
    const calls = tc_val.array.items;

    if (choice_opt) |c_val| {
        const tc = c_val.string;
        if (std.mem.eql(u8, tc, "required")) {
            if (calls.len == 0) {
                return "llm tool_choice violation: expected at least one tool call";
            }
        } else if (std.mem.eql(u8, tc, "none")) {
            if (calls.len > 0) {
                return "llm tool_choice violation: tool calls returned when tool_choice is \"none\"";
            }
        } else if (!std.mem.eql(u8, tc, "auto")) {
            var matched = false;
            for (calls) |call| {
                if (call == .object) {
                    if (call.object.get("name")) |n| {
                        if (n == .string and std.mem.eql(u8, n.string, tc)) {
                            matched = true;
                            break;
                        }
                    }
                }
            }
            if (!matched) {
                return try std.fmt.allocPrint(
                    arena,
                    "llm tool_choice violation: expected call to tool \"{s}\"",
                    .{tc},
                );
            }
        }
    }

    if (tools_opt) |tools_val| {
        for (calls) |call| {
            if (call != .object) return "llm tool call must be an object";
            const cname_val = call.object.get("name") orelse return "llm tool call missing \"name\"";
            if (cname_val != .string or cname_val.string.len == 0) return "llm tool call \"name\" must be a non-empty string";

            var matched_spec: ?std.json.ObjectMap = null;
            for (tools_val.array.items) |spec_item| {
                if (std.mem.eql(u8, spec_item.object.get("name").?.string, cname_val.string)) {
                    matched_spec = spec_item.object;
                    break;
                }
            }
            const spec = matched_spec orelse return try std.fmt.allocPrint(
                arena,
                "llm called undeclared tool \"{s}\"",
                .{cname_val.string},
            );
            const args_val = call.object.get("arguments") orelse return "llm tool call missing \"arguments\"";
            if (args_val != .object) {
                return try std.fmt.allocPrint(
                    arena,
                    "llm tool \"{s}\" arguments must be a JSON object",
                    .{cname_val.string},
                );
            }
            const params = spec.get("parameters").?.object;
            if (params.get("required")) |req_list| {
                for (req_list.array.items) |req_key| {
                    if (!args_val.object.contains(req_key.string)) {
                        return try std.fmt.allocPrint(
                            arena,
                            "llm tool \"{s}\" missing required argument \"{s}\"",
                            .{ cname_val.string, req_key.string },
                        );
                    }
                }
            }
            if (params.get("properties")) |props_val| {
                for (props_val.object.keys()) |prop_name| {
                    const val = args_val.object.get(prop_name) orelse continue;
                    const prop_spec = props_val.object.get(prop_name).?.object;
                    const expected_type = (prop_spec.get("type") orelse continue).string;
                    if (!matchesJsonType(val, expected_type)) {
                        return try std.fmt.allocPrint(
                            arena,
                            "llm tool \"{s}\" argument \"{s}\" must have type \"{s}\"",
                            .{ cname_val.string, prop_name, expected_type },
                        );
                    }
                }
            }
        }
    }
    return null;
}

fn parseProviderResponse(
    arena: Allocator,
    provider: Provider,
    default_model: []const u8,
    body: []const u8,
    has_tools: bool,
    on_chunk: ?Executor.ChunkSink,
) Allocator.Error!Executor.Outcome {
    const trimmed = std.mem.trimStart(u8, body, &std.ascii.whitespace);
    if (std.mem.startsWith(u8, trimmed, "data:") or std.mem.startsWith(u8, trimmed, "event:")) {
        return parseSseResponse(arena, provider, default_model, trimmed, has_tools, on_chunk);
    }

    const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, trimmed, .{}) catch {
        return .{ .failure = "LLM returned invalid JSON", .usage = .{ .model = default_model } };
    };
    if (parsed != .object) {
        return .{ .failure = "LLM response must be a JSON object", .usage = .{ .model = default_model } };
    }
    const obj = parsed.object;
    const usage = extractUsage(obj, default_model);

    var tool_calls: std.ArrayList(ToolCall) = .empty;
    var parse_err: ?[]const u8 = null;
    switch (provider) {
        .openai => try extractOpenAiToolCalls(arena, obj, &tool_calls, &parse_err),
        .anthropic => try extractAnthropicToolCalls(arena, obj, &tool_calls),
    }
    if (parse_err) |msg| return .{ .failure = msg, .usage = usage };

    const maybe_text = switch (provider) {
        .openai => extractOpenAiText(obj),
        .anthropic => try extractAnthropicText(arena, obj),
    };

    if (has_tools or tool_calls.items.len > 0) {
        const text = maybe_text orelse "";
        if (text.len > 0) {
            if (on_chunk) |sink| sink.emit(text);
        }
        const canonical = try formatCanonicalToolOutput(arena, text, tool_calls.items);
        return .{ .output = canonical, .usage = usage };
    }

    const text = maybe_text orelse return .{
        .failure = "LLM response missing assistant content",
        .usage = usage,
    };

    if (on_chunk) |sink| sink.emit(text);
    return .{ .output = text, .usage = usage };
}

fn extractOpenAiToolCalls(
    arena: Allocator,
    obj: std.json.ObjectMap,
    out: *std.ArrayList(ToolCall),
    parse_err: *?[]const u8,
) Allocator.Error!void {
    const choices = obj.get("choices") orelse return;
    if (choices != .array or choices.array.items.len == 0) return;
    const first = choices.array.items[0];
    if (first != .object) return;
    const msg = first.object.get("message") orelse return;
    if (msg != .object) return;
    const tcs = msg.object.get("tool_calls") orelse return;
    if (tcs != .array) return;

    for (tcs.array.items) |item| {
        if (item != .object) continue;
        const id = if (item.object.get("id")) |v| (if (v == .string) v.string else "") else "";
        const fn_val = item.object.get("function") orelse continue;
        if (fn_val != .object) continue;
        const name_val = fn_val.object.get("name") orelse continue;
        if (name_val != .string or name_val.string.len == 0) continue;

        const args_val: std.json.Value = blk: {
            const raw_args = fn_val.object.get("arguments") orelse break :blk .{ .object = .empty };
            if (raw_args == .object) break :blk raw_args;
            if (raw_args != .string) {
                parse_err.* = "LLM tool call arguments must be a JSON string or object";
                return;
            }
            const trimmed = std.mem.trim(u8, raw_args.string, &std.ascii.whitespace);
            if (trimmed.len == 0) break :blk .{ .object = .empty };
            break :blk std.json.parseFromSliceLeaky(std.json.Value, arena, trimmed, .{}) catch {
                parse_err.* = "LLM tool call arguments are not valid JSON";
                return;
            };
        };

        try out.append(arena, .{
            .id = id,
            .name = name_val.string,
            .arguments = args_val,
        });
    }
}

fn extractAnthropicToolCalls(
    arena: Allocator,
    obj: std.json.ObjectMap,
    out: *std.ArrayList(ToolCall),
) Allocator.Error!void {
    const content = obj.get("content") orelse return;
    if (content != .array) return;
    for (content.array.items) |block| {
        if (block != .object) continue;
        const btype = block.object.get("type") orelse continue;
        if (btype != .string or !std.mem.eql(u8, btype.string, "tool_use")) continue;
        const name_val = block.object.get("name") orelse continue;
        if (name_val != .string or name_val.string.len == 0) continue;
        const id = if (block.object.get("id")) |v| (if (v == .string) v.string else "") else "";
        const input_val = block.object.get("input") orelse std.json.Value{ .object = .empty };
        try out.append(arena, .{
            .id = id,
            .name = name_val.string,
            .arguments = input_val,
        });
    }
}

fn getOrCreatePartialToolCall(
    arena: Allocator,
    partials: *std.ArrayList(PartialToolCall),
    index: usize,
) Allocator.Error!*PartialToolCall {
    for (partials.items) |*p| {
        if (p.index == index) return p;
    }
    try partials.append(arena, .{ .index = index });
    return &partials.items[partials.items.len - 1];
}

fn parseSseResponse(
    arena: Allocator,
    provider: Provider,
    default_model: []const u8,
    body: []const u8,
    has_tools: bool,
    on_chunk: ?Executor.ChunkSink,
) Allocator.Error!Executor.Outcome {
    var out: std.ArrayList(u8) = .empty;
    var partials: std.ArrayList(PartialToolCall) = .empty;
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

        if (extractStreamError(obj)) |err_msg| {
            return .{
                .output = out.items,
                .failure = try std.fmt.allocPrint(arena, "LLM stream error: {s}", .{err_msg}),
                .usage = usage,
            };
        }
        if (obj.get("type")) |t| {
            if (t == .string and std.mem.eql(u8, t.string, "message_stop")) break;
        }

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

        switch (provider) {
            .openai => try accumulateOpenAiSseToolCalls(arena, obj, &partials),
            .anthropic => try accumulateAnthropicSseToolCalls(arena, obj, &partials),
        }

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

    if (has_tools or partials.items.len > 0) {
        std.mem.sort(PartialToolCall, partials.items, {}, struct {
            fn lessThan(_: void, lhs: PartialToolCall, rhs: PartialToolCall) bool {
                return lhs.index < rhs.index;
            }
        }.lessThan);

        var tool_calls = try arena.alloc(ToolCall, partials.items.len);
        for (partials.items, 0..) |p, idx| {
            const trimmed = std.mem.trim(u8, p.args_buf.items, &std.ascii.whitespace);
            const args_val: std.json.Value = if (trimmed.len > 0)
                std.json.parseFromSliceLeaky(std.json.Value, arena, trimmed, .{}) catch {
                    return .{
                        .output = out.items,
                        .failure = "LLM streamed tool call arguments are not valid JSON",
                        .usage = usage,
                    };
                }
            else if (p.initial_input) |init_in|
                init_in
            else
                .{ .object = .empty };

            tool_calls[idx] = .{
                .id = p.id,
                .name = p.name.items,
                .arguments = args_val,
            };
        }
        const canonical = try formatCanonicalToolOutput(arena, out.items, tool_calls);
        return .{ .output = canonical, .usage = usage };
    }

    return .{ .output = out.items, .usage = usage };
}

fn accumulateOpenAiSseToolCalls(
    arena: Allocator,
    obj: std.json.ObjectMap,
    partials: *std.ArrayList(PartialToolCall),
) Allocator.Error!void {
    const choices = obj.get("choices") orelse return;
    if (choices != .array or choices.array.items.len == 0) return;
    const first = choices.array.items[0];
    if (first != .object) return;
    const delta = first.object.get("delta") orelse return;
    if (delta != .object) return;
    const tcs = delta.object.get("tool_calls") orelse return;
    if (tcs != .array) return;

    for (tcs.array.items, 0..) |item, fallback_idx| {
        if (item != .object) continue;
        const idx: usize = if (item.object.get("index")) |iv|
            (if (iv == .integer and iv.integer >= 0) @intCast(iv.integer) else fallback_idx)
        else
            fallback_idx;
        const p = try getOrCreatePartialToolCall(arena, partials, idx);
        if (item.object.get("id")) |idv| {
            if (idv == .string and idv.string.len > 0) p.id = idv.string;
        }
        if (item.object.get("function")) |fnv| {
            if (fnv == .object) {
                if (fnv.object.get("name")) |nv| {
                    if (nv == .string and nv.string.len > 0) {
                        try p.name.appendSlice(arena, nv.string);
                    }
                }
                if (fnv.object.get("arguments")) |av| {
                    if (av == .string and av.string.len > 0) {
                        try p.args_buf.appendSlice(arena, av.string);
                    }
                }
            }
        }
    }
}

fn accumulateAnthropicSseToolCalls(
    arena: Allocator,
    obj: std.json.ObjectMap,
    partials: *std.ArrayList(PartialToolCall),
) Allocator.Error!void {
    const ev_type_val = obj.get("type") orelse return;
    if (ev_type_val != .string) return;
    const ev_type = ev_type_val.string;

    const idx: usize = if (obj.get("index")) |iv|
        (if (iv == .integer and iv.integer >= 0) @intCast(iv.integer) else return)
    else
        return;

    if (std.mem.eql(u8, ev_type, "content_block_start")) {
        const cb = obj.get("content_block") orelse return;
        if (cb != .object) return;
        const cb_type = cb.object.get("type") orelse return;
        if (cb_type != .string or !std.mem.eql(u8, cb_type.string, "tool_use")) return;
        const p = try getOrCreatePartialToolCall(arena, partials, idx);
        if (cb.object.get("id")) |idv| {
            if (idv == .string) p.id = idv.string;
        }
        if (cb.object.get("name")) |nv| {
            if (nv == .string) {
                p.name.clearRetainingCapacity();
                try p.name.appendSlice(arena, nv.string);
            }
        }
        if (cb.object.get("input")) |inp| {
            if (inp == .object and inp.object.count() > 0) {
                p.initial_input = inp;
            }
        }
    } else if (std.mem.eql(u8, ev_type, "content_block_delta")) {
        const delta = obj.get("delta") orelse return;
        if (delta != .object) return;
        const dt = delta.object.get("type") orelse return;
        if (dt != .string or !std.mem.eql(u8, dt.string, "input_json_delta")) return;
        const partial_json = delta.object.get("partial_json") orelse return;
        if (partial_json != .string) return;
        for (partials.items) |*p| {
            if (p.index == idx) {
                try p.args_buf.appendSlice(arena, partial_json.string);
                return;
            }
        }
    }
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

fn extractStreamError(obj: std.json.ObjectMap) ?[]const u8 {
    if (obj.get("error")) |e| {
        if (e == .string and e.string.len > 0) return e.string;
        if (e == .object) {
            if (e.object.get("message")) |m| {
                if (m == .string and m.string.len > 0) return m.string;
            }
            if (e.object.get("type")) |t| {
                if (t == .string and t.string.len > 0) return t.string;
            }
        }
    }
    if (obj.get("type")) |t| {
        if (t == .string and std.mem.eql(u8, t.string, "error")) return "upstream stream error";
    }
    return null;
}

fn extractAnthropicDelta(obj: std.json.ObjectMap) ?[]const u8 {
    if (obj.get("type")) |t| {
        if (t == .string and std.mem.eql(u8, t.string, "content_block_start")) {
            if (obj.get("content_block")) |cb| {
                if (cb == .object) {
                    const cb_type = cb.object.get("type");
                    if (cb_type != null and cb_type.? == .string and std.mem.eql(u8, cb_type.?.string, "text")) {
                        if (cb.object.get("text")) |txt| {
                            if (txt == .string and txt.string.len > 0) return txt.string;
                        }
                    }
                }
            }
            return null;
        }
    }
    const delta = obj.get("delta") orelse return null;
    if (delta != .object) return null;
    if (delta.object.get("type")) |dt| {
        if (dt != .string or !std.mem.eql(u8, dt.string, "text_delta")) return null;
    }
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

test "streams Anthropic Messages SSE events, handles SSE errors, and enforces response_format schemas" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. Upfront response_format validation rejects unknown fields and invalid required lists.
    {
        var bad_rf: std.json.ObjectMap = .empty;
        try bad_rf.put(a, "type", .{ .string = "text" });
        var req_arr: std.json.Array = .init(a);
        try req_arr.append(.{ .string = "summary" });
        try bad_rf.put(a, "required", .{ .array = req_arr });

        var bad_with: std.json.ObjectMap = .empty;
        try bad_with.put(a, "model", .{ .string = "claude-3-7-sonnet" });
        try bad_with.put(a, "prompt", .{ .string = "hi" });
        try bad_with.put(a, "response_format", .{ .object = bad_rf });
        try testing.expect((try validateConfig(a, bad_with)) != null);
    }

    // 2. Anthropic SSE streaming with structured JSON verification and error event handling.
    const Mock = struct {
        mode: enum { valid_json_sse, invalid_json_sse, sse_error } = .valid_json_sse,
        saw_stream_true: bool = false,

        fn fetchFn(ptr: ?*const anyopaque, _: Allocator, _: Io, req: http_transport.Request, _: *[]const u8) http_transport.Error!http_transport.Response {
            const self: *@This() = @ptrCast(@alignCast(@constCast(ptr.?)));
            if (req.body) |b| {
                if (std.mem.indexOf(u8, b, "\"stream\":true") != null) self.saw_stream_true = true;
            }
            return switch (self.mode) {
                .valid_json_sse => .{
                    .status = 200,
                    .body =
                    \\event: message_start
                    \\data: {"type":"message_start","message":{"model":"claude-3-7-sonnet-20250219","usage":{"input_tokens":28,"output_tokens":1}}}
                    \\
                    \\event: content_block_start
                    \\data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}
                    \\
                    \\event: ping
                    \\data: {"type":"ping"}
                    \\
                    \\event: content_block_delta
                    \\data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"{\"verdict\":\"ship\""}}
                    \\
                    \\event: content_block_delta
                    \\data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":",\"score\":9}"}}
                    \\
                    \\event: message_delta
                    \\data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":14}}
                    \\
                    \\event: message_stop
                    \\data: {"type":"message_stop"}
                    ,
                },
                .invalid_json_sse => .{
                    .status = 200,
                    .body =
                    \\event: message_start
                    \\data: {"type":"message_start","message":{"model":"claude-3-7-sonnet","usage":{"input_tokens":12,"output_tokens":1}}}
                    \\
                    \\event: content_block_delta
                    \\data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"{\"verdict\":\"only_one_key\"}"}}
                    \\
                    \\event: message_delta
                    \\data: {"type":"message_delta","usage":{"output_tokens":7}}
                    ,
                },
                .sse_error => .{
                    .status = 200,
                    .body =
                    \\event: message_start
                    \\data: {"type":"message_start","message":{"model":"claude-3-7-sonnet","usage":{"input_tokens":5,"output_tokens":0}}}
                    \\
                    \\event: error
                    \\data: {"type":"error","error":{"type":"overloaded_error","message":"Anthropic overloaded"}}
                    ,
                },
            };
        }

        fn getenvFn(_: ?*const anyopaque, name: []const u8) ?[]const u8 {
            return if (std.mem.eql(u8, name, "ANTHROPIC_API_KEY")) "ant-test" else null;
        }
    };

    var mock: Mock = .{};
    const transport: http_transport.Transport = .{ .ptr = &mock, .fetchFn = Mock.fetchFn, .getenvFn = Mock.getenvFn };
    const exec = custom(&transport);

    var req_keys: std.json.Array = .init(a);
    try req_keys.append(.{ .string = "verdict" });
    try req_keys.append(.{ .string = "score" });

    var score_prop: std.json.ObjectMap = .empty;
    try score_prop.put(a, "type", .{ .string = "integer" });
    var props: std.json.ObjectMap = .empty;
    try props.put(a, "score", .{ .object = score_prop });
    var schema: std.json.ObjectMap = .empty;
    try schema.put(a, "type", .{ .string = "object" });
    try schema.put(a, "required", .{ .array = req_keys });
    try schema.put(a, "properties", .{ .object = props });

    var rf: std.json.ObjectMap = .empty;
    try rf.put(a, "type", .{ .string = "json_schema" });
    try rf.put(a, "name", .{ .string = "review_result" });
    try rf.put(a, "schema", .{ .object = schema });

    var with: std.json.ObjectMap = .empty;
    try with.put(a, "provider", .{ .string = "anthropic" });
    try with.put(a, "model", .{ .string = "claude-3-7-sonnet" });
    try with.put(a, "prompt", .{ .string = "Review code" });
    try with.put(a, "stream", .{ .bool = true });
    try with.put(a, "response_format", .{ .object = rf });
    try testing.expectEqual(null, try exec.validate(a, with));

    const ChunkState = struct {
        count: usize = 0,
        fn onChunk(ptr: ?*anyopaque, _: []const u8) void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.count += 1;
        }
    };
    var cs: ChunkState = .{};
    const ok_res = try exec.execute(a, testing.io, .{
        .node_id = "rev",
        .with = with,
        .on_chunk = .{ .ptr = &cs, .writeFn = ChunkState.onChunk },
    });
    try testing.expect(mock.saw_stream_true);
    try testing.expectEqual(null, ok_res.failure);
    try testing.expectEqual(2, cs.count);
    try testing.expectEqualStrings("{\"verdict\":\"ship\",\"score\":9}", ok_res.output);
    try testing.expectEqualStrings("claude-3-7-sonnet-20250219", ok_res.usage.model);
    try testing.expectEqual(28, ok_res.usage.input_tokens.?);
    try testing.expectEqual(14, ok_res.usage.output_tokens.?);

    // Missing required key "score" -> deterministic failure preserving token usage.
    mock.mode = .invalid_json_sse;
    const missing_key = try exec.execute(a, testing.io, .{ .node_id = "rev", .with = with });
    try testing.expect(missing_key.failure != null);
    try testing.expect(std.mem.indexOf(u8, missing_key.failure.?, "missing required key \"score\"") != null);
    try testing.expectEqual(12, missing_key.usage.input_tokens.?);
    try testing.expectEqual(7, missing_key.usage.output_tokens.?);

    // Mid-stream SSE error event -> deterministic failure.
    mock.mode = .sse_error;
    const err_res = try exec.execute(a, testing.io, .{ .node_id = "rev", .with = with });
    try testing.expect(err_res.failure != null);
    try testing.expect(std.mem.indexOf(u8, err_res.failure.?, "Anthropic overloaded") != null);
}

test "validates and executes OpenAI and Anthropic batch and SSE tool calls with tool_choice enforcement" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Build tool definition: lookup_weather(city: string)
    var city_prop: std.json.ObjectMap = .empty;
    try city_prop.put(a, "type", .{ .string = "string" });
    var props: std.json.ObjectMap = .empty;
    try props.put(a, "city", .{ .object = city_prop });
    var req_arr: std.json.Array = .init(a);
    try req_arr.append(.{ .string = "city" });
    var params: std.json.ObjectMap = .empty;
    try params.put(a, "type", .{ .string = "object" });
    try params.put(a, "required", .{ .array = req_arr });
    try params.put(a, "properties", .{ .object = props });

    var tool_obj: std.json.ObjectMap = .empty;
    try tool_obj.put(a, "name", .{ .string = "lookup_weather" });
    try tool_obj.put(a, "description", .{ .string = "Get current weather" });
    try tool_obj.put(a, "parameters", .{ .object = params });
    var tools_arr: std.json.Array = .init(a);
    try tools_arr.append(.{ .object = tool_obj });

    // Upfront validation: undeclared named tool_choice fails.
    {
        var bad_tc: std.json.ObjectMap = .empty;
        try bad_tc.put(a, "model", .{ .string = "gpt-4o-mini" });
        try bad_tc.put(a, "prompt", .{ .string = "Weather?" });
        try bad_tc.put(a, "tools", .{ .array = tools_arr });
        try bad_tc.put(a, "tool_choice", .{ .string = "undeclared_fn" });
        const prob = (try validateConfig(a, bad_tc)).?;
        try testing.expect(std.mem.indexOf(u8, prob, "undeclared tool") != null);
    }

    const Mock = struct {
        mode: enum { openai_batch, openai_sse, openai_no_tool, anthropic_batch, anthropic_sse } = .openai_batch,
        last_body: []const u8 = "",

        fn fetchFn(ptr: ?*const anyopaque, alloc: Allocator, _: Io, req: http_transport.Request, _: *[]const u8) http_transport.Error!http_transport.Response {
            const self: *@This() = @ptrCast(@alignCast(@constCast(ptr.?)));
            if (req.body) |b| self.last_body = try alloc.dupe(u8, b);
            return switch (self.mode) {
                .openai_batch => .{
                    .status = 200,
                    .body =
                    \\{"model":"gpt-4o-mini","choices":[{"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"lookup_weather","arguments":"{\"city\":\"Zurich\"}"}}]}}],"usage":{"prompt_tokens":15,"completion_tokens":9}}
                    ,
                },
                .openai_sse => .{
                    .status = 200,
                    .body =
                    \\data: {"model":"gpt-4o-mini","choices":[{"delta":{"content":"Checking..."}}]}
                    \\
                    \\data: {"model":"gpt-4o-mini","choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_sse","type":"function","function":{"name":"lookup_weather","arguments":"{\"ci"}}]}}]}
                    \\
                    \\data: {"model":"gpt-4o-mini","choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"ty\":\"Tokyo\"}"}}]}}],"usage":{"prompt_tokens":18,"completion_tokens":11}}
                    \\
                    \\data: [DONE]
                    ,
                },
                .openai_no_tool => .{
                    .status = 200,
                    .body =
                    \\{"model":"gpt-4o-mini","choices":[{"message":{"role":"assistant","content":"No tool needed"}}],"usage":{"prompt_tokens":10,"completion_tokens":4}}
                    ,
                },
                .anthropic_batch => .{
                    .status = 200,
                    .body =
                    \\{"model":"claude-3-7-sonnet","content":[{"type":"text","text":"Calling weather"},{"type":"tool_use","id":"toolu_1","name":"lookup_weather","input":{"city":"Paris"}}],"usage":{"input_tokens":22,"output_tokens":12}}
                    ,
                },
                .anthropic_sse => .{
                    .status = 200,
                    .body =
                    \\event: message_start
                    \\data: {"type":"message_start","message":{"model":"claude-3-7-sonnet","usage":{"input_tokens":25,"output_tokens":1}}}
                    \\
                    \\event: content_block_start
                    \\data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_sse","name":"lookup_weather","input":{}}}
                    \\
                    \\event: content_block_delta
                    \\data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"city\":"}}
                    \\
                    \\event: content_block_delta
                    \\data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"\"Berlin\"}"}}
                    \\
                    \\event: message_delta
                    \\data: {"type":"message_delta","usage":{"output_tokens":16}}
                    \\
                    \\event: message_stop
                    \\data: {"type":"message_stop"}
                    ,
                },
            };
        }

        fn getenvFn(_: ?*const anyopaque, name: []const u8) ?[]const u8 {
            if (std.mem.eql(u8, name, "OPENAI_API_KEY")) return "sk-test";
            if (std.mem.eql(u8, name, "ANTHROPIC_API_KEY")) return "ant-test";
            return null;
        }
    };

    var mock: Mock = .{};
    const transport: http_transport.Transport = .{ .ptr = &mock, .fetchFn = Mock.fetchFn, .getenvFn = Mock.getenvFn };
    const exec = custom(&transport);

    var oai_with: std.json.ObjectMap = .empty;
    try oai_with.put(a, "model", .{ .string = "gpt-4o-mini" });
    try oai_with.put(a, "prompt", .{ .string = "Weather?" });
    try oai_with.put(a, "tools", .{ .array = tools_arr });
    try oai_with.put(a, "tool_choice", .{ .string = "lookup_weather" });
    try testing.expectEqual(null, try exec.validate(a, oai_with));

    // 1. OpenAI batch tool call
    const r1 = try exec.execute(a, testing.io, .{ .node_id = "agent", .with = oai_with });
    try testing.expectEqual(null, r1.failure);
    try testing.expect(std.mem.indexOf(u8, mock.last_body, "\"type\":\"function\"") != null);
    try testing.expectEqualStrings(
        "{\"text\":\"\",\"tool_calls\":[{\"id\":\"call_1\",\"name\":\"lookup_weather\",\"arguments\":{\"city\":\"Zurich\"}}]}",
        r1.output,
    );

    // 2. OpenAI SSE streaming tool call
    mock.mode = .openai_sse;
    const r2 = try exec.execute(a, testing.io, .{ .node_id = "agent", .with = oai_with });
    try testing.expectEqual(null, r2.failure);
    try testing.expectEqualStrings(
        "{\"text\":\"Checking...\",\"tool_calls\":[{\"id\":\"call_sse\",\"name\":\"lookup_weather\",\"arguments\":{\"city\":\"Tokyo\"}}]}",
        r2.output,
    );
    try testing.expectEqual(18, r2.usage.input_tokens.?);
    try testing.expectEqual(11, r2.usage.output_tokens.?);

    // 3. Post-generation tool_choice enforcement fails when required tool wasn't called
    mock.mode = .openai_no_tool;
    const r3 = try exec.execute(a, testing.io, .{ .node_id = "agent", .with = oai_with });
    try testing.expect(r3.failure != null);
    try testing.expect(std.mem.indexOf(u8, r3.failure.?, "tool_choice violation") != null);

    // 4. Anthropic batch tool_use
    var ant_with: std.json.ObjectMap = .empty;
    try ant_with.put(a, "provider", .{ .string = "anthropic" });
    try ant_with.put(a, "model", .{ .string = "claude-3-7-sonnet" });
    try ant_with.put(a, "prompt", .{ .string = "Weather?" });
    try ant_with.put(a, "tools", .{ .array = tools_arr });
    try ant_with.put(a, "tool_choice", .{ .string = "required" });
    try testing.expectEqual(null, try exec.validate(a, ant_with));

    mock.mode = .anthropic_batch;
    const r4 = try exec.execute(a, testing.io, .{ .node_id = "agent", .with = ant_with });
    try testing.expectEqual(null, r4.failure);
    try testing.expect(std.mem.indexOf(u8, mock.last_body, "\"input_schema\"") != null);
    try testing.expect(std.mem.indexOf(u8, mock.last_body, "\"type\":\"any\"") != null);
    try testing.expectEqualStrings(
        "{\"text\":\"Calling weather\",\"tool_calls\":[{\"id\":\"toolu_1\",\"name\":\"lookup_weather\",\"arguments\":{\"city\":\"Paris\"}}]}",
        r4.output,
    );

    // 5. Anthropic SSE streaming input_json_delta
    mock.mode = .anthropic_sse;
    const r5 = try exec.execute(a, testing.io, .{ .node_id = "agent", .with = ant_with });
    try testing.expectEqual(null, r5.failure);
    try testing.expectEqualStrings(
        "{\"text\":\"\",\"tool_calls\":[{\"id\":\"toolu_sse\",\"name\":\"lookup_weather\",\"arguments\":{\"city\":\"Berlin\"}}]}",
        r5.output,
    );
    try testing.expectEqual(25, r5.usage.input_tokens.?);
    try testing.expectEqual(16, r5.usage.output_tokens.?);
}
