//! Validates untrusted upstream outputs before downstream nodes consume them.
//!
//! Portable across native and WASM targets. Supports text assertions
//! (`not_empty`, `max_bytes`, `contains`, `forbid`), JSON syntax checks
//! (`format`), and zero-dependency recursive JSON Schema validation (`schema`).
//! On success, forwards the checked payload unchanged so downstream nodes can
//! depend directly on the guard node.

const std = @import("std");
const Executor = @import("../Executor.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

const max_schema_depth: usize = 64;

pub const executor: Executor = .{
    .vtable = &.{
        .validate = validateVTable,
        .validateReferences = validateReferencesVTable,
        .execute = executeVTable,
    },
};

pub fn validateConfig(arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    var checks: usize = 0;
    for (with.keys()) |key| {
        if (std.mem.eql(u8, key, "from")) {
            const v = with.get(key).?;
            if (v != .string or v.string.len == 0) return "guard: \"from\" must be a non-empty string";
        } else if (std.mem.eql(u8, key, "not_empty")) {
            if (with.get(key).? != .bool) return "guard: \"not_empty\" must be a boolean";
            checks += 1;
        } else if (std.mem.eql(u8, key, "max_bytes")) {
            const v = with.get(key).?;
            if (v != .integer or v.integer <= 0) return "guard: \"max_bytes\" must be a positive integer";
            checks += 1;
        } else if (std.mem.eql(u8, key, "contains")) {
            const v = with.get(key).?;
            if (v != .string or v.string.len == 0) return "guard: \"contains\" must be a non-empty string";
            checks += 1;
        } else if (std.mem.eql(u8, key, "forbid")) {
            const v = with.get(key).?;
            switch (v) {
                .string => |s| if (s.len == 0) return "guard: \"forbid\" string must not be empty",
                .array => |arr| {
                    if (arr.items.len == 0) return "guard: \"forbid\" list must not be empty";
                    for (arr.items) |item| {
                        if (item != .string or item.string.len == 0)
                            return "guard: \"forbid\" items must be non-empty strings";
                    }
                },
                else => return "guard: \"forbid\" must be a string or list of strings",
            }
            checks += 1;
        } else if (std.mem.eql(u8, key, "format")) {
            const v = with.get(key).?;
            if (v != .string) return "guard: \"format\" must be a string";
            const ok = std.mem.eql(u8, v.string, "json") or
                std.mem.eql(u8, v.string, "json_object") or
                std.mem.eql(u8, v.string, "json_array");
            if (!ok) return "guard: \"format\" must be \"json\", \"json_object\", or \"json_array\"";
            checks += 1;
        } else if (std.mem.eql(u8, key, "schema")) {
            const v = with.get(key).?;
            if (v != .object) return "guard: \"schema\" must be a JSON object";
            if (try validateJsonSchema(arena, v.object, "", 0)) |problem| return problem;
            checks += 1;
        } else {
            return try std.fmt.allocPrint(arena, "guard: unknown option \"{s}\"", .{key});
        }
    }
    if (checks == 0) return "guard: specify at least one check";
    return null;
}

pub fn validateConfigReferences(
    arena: Allocator,
    with: std.json.ObjectMap,
    refs: Executor.References,
) Allocator.Error!?[]const u8 {
    if (with.get("from")) |from_val| {
        if (!refs.dependsOn(from_val.string)) {
            return try std.fmt.allocPrint(
                arena,
                "guard: \"from\" references \"{s}\", which is not in depends_on",
                .{from_val.string},
            );
        }
    } else if (refs.depends_on.len == 0) {
        return "guard: requires at least one dependency in depends_on";
    }
    return null;
}

pub fn eval(arena: Allocator, request: Executor.Request) Allocator.Error!Executor.Outcome {
    const payload: []const u8 = payload: {
        if (request.with.get("from")) |from_val| {
            for (request.inputs) |in| {
                if (std.mem.eql(u8, in.node, from_val.string)) break :payload in.output;
            }
            return .{ .failure = try std.fmt.allocPrint(arena, "unknown upstream input \"{s}\"", .{from_val.string}) };
        }
        if (request.inputs.len != 1) {
            return .{ .failure = "guard requires \"from\" unless the node has exactly one dependency" };
        }
        break :payload request.inputs[0].output;
    };

    if (request.with.get("not_empty")) |v| {
        if (v.bool and std.mem.trim(u8, payload, &std.ascii.whitespace).len == 0) {
            return .{ .failure = "guard failed: output is empty" };
        }
    }
    if (request.with.get("max_bytes")) |v| {
        const limit: usize = @intCast(v.integer);
        if (payload.len > limit) {
            return .{
                .failure = try std.fmt.allocPrint(arena, "guard failed: output length {d} exceeds max_bytes {d}", .{ payload.len, limit }),
            };
        }
    }
    if (request.with.get("contains")) |v| {
        if (std.mem.indexOf(u8, payload, v.string) == null) {
            return .{
                .failure = try std.fmt.allocPrint(arena, "guard failed: output does not contain \"{s}\"", .{v.string}),
            };
        }
    }
    if (request.with.get("forbid")) |v| {
        switch (v) {
            .string => |needle| if (std.mem.indexOf(u8, payload, needle) != null) {
                return .{ .failure = try std.fmt.allocPrint(arena, "guard failed: forbidden text \"{s}\" present", .{needle}) };
            },
            .array => |arr| for (arr.items) |item| {
                if (std.mem.indexOf(u8, payload, item.string) != null) {
                    return .{ .failure = try std.fmt.allocPrint(arena, "guard failed: forbidden text \"{s}\" present", .{item.string}) };
                }
            },
            else => unreachable,
        }
    }

    var parsed_json: ?std.json.Value = null;
    if (request.with.get("format")) |v| {
        const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, payload, .{}) catch {
            return .{ .failure = "guard failed: output is not valid JSON" };
        };
        if (std.mem.eql(u8, v.string, "json_object") and parsed != .object) {
            return .{ .failure = "guard failed: output is not a JSON object" };
        }
        if (std.mem.eql(u8, v.string, "json_array") and parsed != .array) {
            return .{ .failure = "guard failed: output is not a JSON array" };
        }
        parsed_json = parsed;
    }

    if (request.with.get("schema")) |schema_val| {
        const parsed = parsed_json orelse (std.json.parseFromSliceLeaky(std.json.Value, arena, payload, .{}) catch {
            return .{ .failure = "guard failed: output is not valid JSON" };
        });
        if (try checkJsonSchema(arena, schema_val.object, parsed, "")) |violation| {
            return .{ .failure = violation };
        }
    }

    return .{ .output = payload };
}

fn isValidSchemaTypeName(name: []const u8) bool {
    return std.mem.eql(u8, name, "object") or
        std.mem.eql(u8, name, "array") or
        std.mem.eql(u8, name, "string") or
        std.mem.eql(u8, name, "number") or
        std.mem.eql(u8, name, "integer") or
        std.mem.eql(u8, name, "boolean") or
        std.mem.eql(u8, name, "null");
}

fn jsonNumber(val: std.json.Value) ?f64 {
    return switch (val) {
        .integer => |i| @floatFromInt(i),
        .float => |f| if (std.math.isFinite(f)) f else null,
        .number_string => |s| blk: {
            const f = std.fmt.parseFloat(f64, s) catch break :blk null;
            break :blk if (std.math.isFinite(f)) f else null;
        },
        else => null,
    };
}

fn nonNegativeInt(val: std.json.Value) ?usize {
    return switch (val) {
        .integer => |i| if (i >= 0) @intCast(i) else null,
        else => null,
    };
}

fn pathDisplay(path: []const u8) []const u8 {
    return if (path.len == 0) "/" else path;
}

fn appendPointerToken(arena: Allocator, base: []const u8, token: []const u8) Allocator.Error![]const u8 {
    var buf: std.ArrayList(u8) = .empty;
    try buf.appendSlice(arena, base);
    try buf.append(arena, '/');
    for (token) |ch| {
        if (ch == '~') {
            try buf.appendSlice(arena, "~0");
        } else if (ch == '/') {
            try buf.appendSlice(arena, "~1");
        } else {
            try buf.append(arena, ch);
        }
    }
    return buf.items;
}

fn appendPointerIndex(arena: Allocator, base: []const u8, idx: usize) Allocator.Error![]const u8 {
    return std.fmt.allocPrint(arena, "{s}/{d}", .{ base, idx });
}

fn validateJsonSchema(
    arena: Allocator,
    schema: std.json.ObjectMap,
    path: []const u8,
    depth: usize,
) Allocator.Error!?[]const u8 {
    if (depth > max_schema_depth) {
        return "guard: \"schema\" exceeds maximum nesting depth (64)";
    }

    var min_len: ?usize = null;
    var max_len: ?usize = null;
    var min_num: ?f64 = null;
    var max_num: ?f64 = null;
    var min_items: ?usize = null;
    var max_items: ?usize = null;

    for (schema.keys()) |key| {
        const val = schema.get(key).?;
        if (std.mem.eql(u8, key, "type")) {
            switch (val) {
                .string => |s| if (!isValidSchemaTypeName(s)) {
                    return try std.fmt.allocPrint(
                        arena,
                        "guard: invalid schema \"type\" \"{s}\" at \"{s}\"",
                        .{ s, pathDisplay(path) },
                    );
                },
                .array => |arr| {
                    if (arr.items.len == 0) {
                        return try std.fmt.allocPrint(
                            arena,
                            "guard: schema \"type\" list at \"{s}\" must not be empty",
                            .{pathDisplay(path)},
                        );
                    }
                    for (arr.items, 0..) |item, i| {
                        if (item != .string or !isValidSchemaTypeName(item.string)) {
                            return try std.fmt.allocPrint(
                                arena,
                                "guard: invalid schema \"type\" entry at \"{s}\"",
                                .{pathDisplay(path)},
                            );
                        }
                        for (arr.items[0..i]) |prev| {
                            if (std.mem.eql(u8, prev.string, item.string)) {
                                return try std.fmt.allocPrint(
                                    arena,
                                    "guard: duplicate schema \"type\" \"{s}\" at \"{s}\"",
                                    .{ item.string, pathDisplay(path) },
                                );
                            }
                        }
                    }
                },
                else => return try std.fmt.allocPrint(
                    arena,
                    "guard: schema \"type\" at \"{s}\" must be a type string or list of type strings",
                    .{pathDisplay(path)},
                ),
            }
        } else if (std.mem.eql(u8, key, "required")) {
            if (val != .array) {
                return try std.fmt.allocPrint(
                    arena,
                    "guard: schema \"required\" at \"{s}\" must be a list of property names",
                    .{pathDisplay(path)},
                );
            }
            for (val.array.items, 0..) |item, i| {
                if (item != .string or item.string.len == 0) {
                    return try std.fmt.allocPrint(
                        arena,
                        "guard: schema \"required\" entries at \"{s}\" must be non-empty strings",
                        .{pathDisplay(path)},
                    );
                }
                for (val.array.items[0..i]) |prev| {
                    if (std.mem.eql(u8, prev.string, item.string)) {
                        return try std.fmt.allocPrint(
                            arena,
                            "guard: duplicate property \"{s}\" in schema \"required\" at \"{s}\"",
                            .{ item.string, pathDisplay(path) },
                        );
                    }
                }
            }
        } else if (std.mem.eql(u8, key, "properties")) {
            if (val != .object) {
                return try std.fmt.allocPrint(
                    arena,
                    "guard: schema \"properties\" at \"{s}\" must be an object",
                    .{pathDisplay(path)},
                );
            }
            for (val.object.keys()) |prop_name| {
                const sub = val.object.get(prop_name).?;
                const sub_path = try appendPointerToken(arena, path, prop_name);
                if (sub != .object) {
                    return try std.fmt.allocPrint(
                        arena,
                        "guard: property schema at \"{s}\" must be an object",
                        .{pathDisplay(sub_path)},
                    );
                }
                if (try validateJsonSchema(arena, sub.object, sub_path, depth + 1)) |problem| return problem;
            }
        } else if (std.mem.eql(u8, key, "additionalProperties")) {
            switch (val) {
                .bool => {},
                .object => |sub_obj| {
                    const sub_path = try appendPointerToken(arena, path, "*");
                    if (try validateJsonSchema(arena, sub_obj, sub_path, depth + 1)) |problem| return problem;
                },
                else => return try std.fmt.allocPrint(
                    arena,
                    "guard: schema \"additionalProperties\" at \"{s}\" must be a boolean or schema object",
                    .{pathDisplay(path)},
                ),
            }
        } else if (std.mem.eql(u8, key, "items")) {
            if (val != .object) {
                return try std.fmt.allocPrint(
                    arena,
                    "guard: schema \"items\" at \"{s}\" must be a schema object",
                    .{pathDisplay(path)},
                );
            }
            const sub_path = try appendPointerToken(arena, path, "items");
            if (try validateJsonSchema(arena, val.object, sub_path, depth + 1)) |problem| return problem;
        } else if (std.mem.eql(u8, key, "enum")) {
            if (val != .array or val.array.items.len == 0) {
                return try std.fmt.allocPrint(
                    arena,
                    "guard: schema \"enum\" at \"{s}\" must be a non-empty list",
                    .{pathDisplay(path)},
                );
            }
        } else if (std.mem.eql(u8, key, "minLength")) {
            min_len = nonNegativeInt(val) orelse return try std.fmt.allocPrint(
                arena,
                "guard: schema \"minLength\" at \"{s}\" must be a non-negative integer",
                .{pathDisplay(path)},
            );
        } else if (std.mem.eql(u8, key, "maxLength")) {
            max_len = nonNegativeInt(val) orelse return try std.fmt.allocPrint(
                arena,
                "guard: schema \"maxLength\" at \"{s}\" must be a non-negative integer",
                .{pathDisplay(path)},
            );
        } else if (std.mem.eql(u8, key, "minimum")) {
            min_num = jsonNumber(val) orelse return try std.fmt.allocPrint(
                arena,
                "guard: schema \"minimum\" at \"{s}\" must be a finite number",
                .{pathDisplay(path)},
            );
        } else if (std.mem.eql(u8, key, "maximum")) {
            max_num = jsonNumber(val) orelse return try std.fmt.allocPrint(
                arena,
                "guard: schema \"maximum\" at \"{s}\" must be a finite number",
                .{pathDisplay(path)},
            );
        } else if (std.mem.eql(u8, key, "minItems")) {
            min_items = nonNegativeInt(val) orelse return try std.fmt.allocPrint(
                arena,
                "guard: schema \"minItems\" at \"{s}\" must be a non-negative integer",
                .{pathDisplay(path)},
            );
        } else if (std.mem.eql(u8, key, "maxItems")) {
            max_items = nonNegativeInt(val) orelse return try std.fmt.allocPrint(
                arena,
                "guard: schema \"maxItems\" at \"{s}\" must be a non-negative integer",
                .{pathDisplay(path)},
            );
        } else {
            return try std.fmt.allocPrint(
                arena,
                "guard: unknown schema keyword \"{s}\" at \"{s}\"",
                .{ key, pathDisplay(path) },
            );
        }
    }

    if (min_len != null and max_len != null and max_len.? < min_len.?) {
        return try std.fmt.allocPrint(
            arena,
            "guard: schema \"maxLength\" ({d}) < \"minLength\" ({d}) at \"{s}\"",
            .{ max_len.?, min_len.?, pathDisplay(path) },
        );
    }
    if (min_num != null and max_num != null and max_num.? < min_num.?) {
        return try std.fmt.allocPrint(
            arena,
            "guard: schema \"maximum\" ({d}) < \"minimum\" ({d}) at \"{s}\"",
            .{ max_num.?, min_num.?, pathDisplay(path) },
        );
    }
    if (min_items != null and max_items != null and max_items.? < min_items.?) {
        return try std.fmt.allocPrint(
            arena,
            "guard: schema \"maxItems\" ({d}) < \"minItems\" ({d}) at \"{s}\"",
            .{ max_items.?, min_items.?, pathDisplay(path) },
        );
    }
    return null;
}

fn matchesJsonType(val: std.json.Value, type_name: []const u8) bool {
    if (std.mem.eql(u8, type_name, "object")) return val == .object;
    if (std.mem.eql(u8, type_name, "array")) return val == .array;
    if (std.mem.eql(u8, type_name, "string")) return val == .string;
    if (std.mem.eql(u8, type_name, "boolean")) return val == .bool;
    if (std.mem.eql(u8, type_name, "null")) return val == .null;
    if (std.mem.eql(u8, type_name, "number")) return jsonNumber(val) != null;
    if (std.mem.eql(u8, type_name, "integer")) {
        return switch (val) {
            .integer => true,
            .float => |f| std.math.isFinite(f) and @trunc(f) == f,
            .number_string => |s| blk: {
                _ = std.fmt.parseInt(i64, s, 10) catch break :blk false;
                break :blk true;
            },
            else => false,
        };
    }
    return false;
}

fn jsonTypeName(val: std.json.Value) []const u8 {
    return switch (val) {
        .object => "object",
        .array => "array",
        .string => "string",
        .integer => "integer",
        .float, .number_string => "number",
        .bool => "boolean",
        .null => "null",
    };
}

fn jsonEqual(a: std.json.Value, b: std.json.Value) bool {
    if (jsonNumber(a)) |na| {
        if (jsonNumber(b)) |nb| return na == nb;
        return false;
    }
    return switch (a) {
        .null => b == .null,
        .bool => |va| b == .bool and va == b.bool,
        .string => |sa| b == .string and std.mem.eql(u8, sa, b.string),
        .array => |aa| blk: {
            if (b != .array or aa.items.len != b.array.items.len) break :blk false;
            for (aa.items, b.array.items) |ia, ib| {
                if (!jsonEqual(ia, ib)) break :blk false;
            }
            break :blk true;
        },
        .object => |oa| blk: {
            if (b != .object or oa.count() != b.object.count()) break :blk false;
            for (oa.keys()) |k| {
                const vb = b.object.get(k) orelse break :blk false;
                if (!jsonEqual(oa.get(k).?, vb)) break :blk false;
            }
            break :blk true;
        },
        .integer, .float, .number_string => false,
    };
}

fn checkJsonSchema(
    arena: Allocator,
    schema: std.json.ObjectMap,
    val: std.json.Value,
    path: []const u8,
) Allocator.Error!?[]const u8 {
    if (schema.get("type")) |t_val| {
        switch (t_val) {
            .string => |expected| {
                if (!matchesJsonType(val, expected)) {
                    return try std.fmt.allocPrint(
                        arena,
                        "guard failed: schema violation at \"{s}\": expected type {s}, got {s}",
                        .{ pathDisplay(path), expected, jsonTypeName(val) },
                    );
                }
            },
            .array => |arr| {
                var matched = false;
                for (arr.items) |item| {
                    if (matchesJsonType(val, item.string)) {
                        matched = true;
                        break;
                    }
                }
                if (!matched) {
                    var allowed: std.ArrayList(u8) = .empty;
                    for (arr.items, 0..) |item, idx| {
                        if (idx > 0) try allowed.appendSlice(arena, "|");
                        try allowed.appendSlice(arena, item.string);
                    }
                    return try std.fmt.allocPrint(
                        arena,
                        "guard failed: schema violation at \"{s}\": expected type {s}, got {s}",
                        .{ pathDisplay(path), allowed.items, jsonTypeName(val) },
                    );
                }
            },
            else => unreachable,
        }
    }

    if (schema.get("enum")) |enum_val| {
        var found = false;
        for (enum_val.array.items) |allowed| {
            if (jsonEqual(val, allowed)) {
                found = true;
                break;
            }
        }
        if (!found) {
            return try std.fmt.allocPrint(
                arena,
                "guard failed: schema violation at \"{s}\": value is not in allowed enum",
                .{pathDisplay(path)},
            );
        }
    }

    if (val == .string) {
        const cp_len = std.unicode.utf8CountCodepoints(val.string) catch val.string.len;
        if (schema.get("minLength")) |ml| {
            const limit = nonNegativeInt(ml).?;
            if (cp_len < limit) {
                return try std.fmt.allocPrint(
                    arena,
                    "guard failed: schema violation at \"{s}\": string length {d} is less than minLength {d}",
                    .{ pathDisplay(path), cp_len, limit },
                );
            }
        }
        if (schema.get("maxLength")) |ml| {
            const limit = nonNegativeInt(ml).?;
            if (cp_len > limit) {
                return try std.fmt.allocPrint(
                    arena,
                    "guard failed: schema violation at \"{s}\": string length {d} exceeds maxLength {d}",
                    .{ pathDisplay(path), cp_len, limit },
                );
            }
        }
    }

    if (jsonNumber(val)) |num| {
        if (schema.get("minimum")) |min_v| {
            const limit = jsonNumber(min_v).?;
            if (num < limit) {
                return try std.fmt.allocPrint(
                    arena,
                    "guard failed: schema violation at \"{s}\": expected number >= {d}, got {d}",
                    .{ pathDisplay(path), limit, num },
                );
            }
        }
        if (schema.get("maximum")) |max_v| {
            const limit = jsonNumber(max_v).?;
            if (num > limit) {
                return try std.fmt.allocPrint(
                    arena,
                    "guard failed: schema violation at \"{s}\": expected number <= {d}, got {d}",
                    .{ pathDisplay(path), limit, num },
                );
            }
        }
    }

    if (val == .array) {
        const items = val.array.items;
        if (schema.get("minItems")) |mi| {
            const limit = nonNegativeInt(mi).?;
            if (items.len < limit) {
                return try std.fmt.allocPrint(
                    arena,
                    "guard failed: schema violation at \"{s}\": array length {d} is less than minItems {d}",
                    .{ pathDisplay(path), items.len, limit },
                );
            }
        }
        if (schema.get("maxItems")) |mi| {
            const limit = nonNegativeInt(mi).?;
            if (items.len > limit) {
                return try std.fmt.allocPrint(
                    arena,
                    "guard failed: schema violation at \"{s}\": array length {d} exceeds maxItems {d}",
                    .{ pathDisplay(path), items.len, limit },
                );
            }
        }
        if (schema.get("items")) |item_schema| {
            for (items, 0..) |elem, idx| {
                const elem_path = try appendPointerIndex(arena, path, idx);
                if (try checkJsonSchema(arena, item_schema.object, elem, elem_path)) |violation| {
                    return violation;
                }
            }
        }
    }

    if (val == .object) {
        const obj = val.object;
        if (schema.get("required")) |req_val| {
            for (req_val.array.items) |req_key| {
                if (!obj.contains(req_key.string)) {
                    return try std.fmt.allocPrint(
                        arena,
                        "guard failed: schema violation at \"{s}\": missing required property \"{s}\"",
                        .{ pathDisplay(path), req_key.string },
                    );
                }
            }
        }
        const maybe_props = if (schema.get("properties")) |p| p.object else null;
        if (maybe_props) |props| {
            for (props.keys()) |prop_name| {
                if (obj.get(prop_name)) |prop_val| {
                    const prop_path = try appendPointerToken(arena, path, prop_name);
                    if (try checkJsonSchema(arena, props.get(prop_name).?.object, prop_val, prop_path)) |violation| {
                        return violation;
                    }
                }
            }
        }
        if (schema.get("additionalProperties")) |addl| {
            for (obj.keys()) |obj_key| {
                const is_declared = if (maybe_props) |props| props.contains(obj_key) else false;
                if (is_declared) continue;
                switch (addl) {
                    .bool => |allowed| if (!allowed) {
                        return try std.fmt.allocPrint(
                            arena,
                            "guard failed: schema violation at \"{s}\": unexpected additional property \"{s}\"",
                            .{ pathDisplay(path), obj_key },
                        );
                    },
                    .object => |sub_schema| {
                        const prop_path = try appendPointerToken(arena, path, obj_key);
                        if (try checkJsonSchema(arena, sub_schema, obj.get(obj_key).?, prop_path)) |violation| {
                            return violation;
                        }
                    },
                    else => unreachable,
                }
            }
        }
    }

    return null;
}

fn validateVTable(_: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    return validateConfig(arena, with);
}

fn validateReferencesVTable(
    _: ?*const anyopaque,
    arena: Allocator,
    with: std.json.ObjectMap,
    refs: Executor.References,
) Allocator.Error!?[]const u8 {
    return validateConfigReferences(arena, with, refs);
}

fn executeVTable(_: ?*const anyopaque, arena: Allocator, _: Io, request: Executor.Request) Executor.ExecuteError!Executor.Outcome {
    return eval(arena, request);
}

const testing = std.testing;

test "forwards output when checks pass and fails clearly on violations" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var with: std.json.ObjectMap = .empty;
    try with.put(a, "not_empty", .{ .bool = true });
    try with.put(a, "max_bytes", .{ .integer = 64 });
    try with.put(a, "format", .{ .string = "json_object" });
    try with.put(a, "forbid", .{ .string = "DROP TABLE" });
    try testing.expectEqual(null, try validateConfig(a, with));

    const ok = try eval(a, .{
        .node_id = "g",
        .with = with,
        .inputs = &.{.{ .node = "llm", .output = "{\"safe\":true}" }},
    });
    try testing.expectEqual(null, ok.failure);
    try testing.expectEqualStrings("{\"safe\":true}", ok.output);

    const forbidden = try eval(a, .{
        .node_id = "g",
        .with = with,
        .inputs = &.{.{ .node = "llm", .output = "{\"sql\":\"DROP TABLE users\"}" }},
    });
    try testing.expect(std.mem.indexOf(u8, forbidden.failure.?, "forbidden text") != null);

    const empty_cfg: std.json.ObjectMap = .empty;
    try testing.expect(try validateConfig(a, empty_cfg) != null);
}

test "validates recursive JSON schemas upfront, checks from references, and reports exact violation paths" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. Reference validation (`from` vs `depends_on`)
    const from_cfg = (try std.json.parseFromSliceLeaky(
        std.json.Value,
        a,
        "{\"from\":\"producer\",\"not_empty\":true}",
        .{},
    )).object;
    try testing.expectEqual(null, try validateConfig(a, from_cfg));
    try testing.expectEqual(
        null,
        try validateConfigReferences(a, from_cfg, .{ .depends_on = &.{"producer"} }),
    );
    const bad_ref = try validateConfigReferences(a, from_cfg, .{ .depends_on = &.{"other"} });
    try testing.expect(bad_ref != null);
    try testing.expect(std.mem.indexOf(u8, bad_ref.?, "not in depends_on") != null);

    // 2. Rejects unknown schema keywords and inverted bounds upfront
    const unknown_kw = (try std.json.parseFromSliceLeaky(
        std.json.Value,
        a,
        "{\"schema\":{\"type\":\"object\",\"properties\":{\"x\":{\"pattern\":\"^[a-z]+$\"}}}}",
        .{},
    )).object;
    const kw_err = try validateConfig(a, unknown_kw);
    try testing.expect(kw_err != null);
    try testing.expect(std.mem.indexOf(u8, kw_err.?, "unknown schema keyword \"pattern\" at \"/x\"") != null);

    const bad_bounds = (try std.json.parseFromSliceLeaky(
        std.json.Value,
        a,
        "{\"schema\":{\"type\":\"number\",\"minimum\":10,\"maximum\":5}}",
        .{},
    )).object;
    try testing.expect(try validateConfig(a, bad_bounds) != null);

    // 3. Evaluates recursive object/array/enum/bounds/additionalProperties schema
    const cfg_val = try std.json.parseFromSliceLeaky(
        std.json.Value,
        a,
        \\{
        \\  "schema": {
        \\    "type": "object",
        \\    "required": ["verdict", "items"],
        \\    "additionalProperties": false,
        \\    "properties": {
        \\      "verdict": { "type": "string", "enum": ["allow", "deny"] },
        \\      "note": { "type": ["string", "null"], "minLength": 2, "maxLength": 10 },
        \\      "items": {
        \\        "type": "array",
        \\        "minItems": 1,
        \\        "maxItems": 3,
        \\        "items": {
        \\          "type": "object",
        \\          "required": ["id", "score"],
        \\          "properties": {
        \\            "id": { "type": "string", "minLength": 1 },
        \\            "score": { "type": "number", "minimum": 0, "maximum": 1 }
        \\          }
        \\        }
        \\      }
        \\    }
        \\  }
        \\}
    ,
        .{},
    );
    const schema_cfg = cfg_val.object;
    try testing.expectEqual(null, try validateConfig(a, schema_cfg));

    const valid_json =
        \\{"verdict":"allow","note":"héllo","items":[{"id":"c1","score":0.92}]}
    ;
    const ok = try eval(a, .{
        .node_id = "check",
        .with = schema_cfg,
        .inputs = &.{.{ .node = "src", .output = valid_json }},
    });
    try testing.expectEqual(null, ok.failure);
    try testing.expectEqualStrings(valid_json, ok.output);

    // Path-specific nested score violation
    const bad_score = try eval(a, .{
        .node_id = "check",
        .with = schema_cfg,
        .inputs = &.{.{ .node = "src", .output = "{\"verdict\":\"allow\",\"items\":[{\"id\":\"c1\",\"score\":-0.2}]}" }},
    });
    try testing.expect(bad_score.failure != null);
    try testing.expect(std.mem.indexOf(u8, bad_score.failure.?, "schema violation at \"/items/0/score\": expected number >= 0") != null);

    // Unexpected additional property
    const bad_extra = try eval(a, .{
        .node_id = "check",
        .with = schema_cfg,
        .inputs = &.{.{ .node = "src", .output = "{\"verdict\":\"allow\",\"items\":[{\"id\":\"c1\",\"score\":0.5}],\"extra\":1}" }},
    });
    try testing.expect(bad_extra.failure != null);
    try testing.expect(std.mem.indexOf(u8, bad_extra.failure.?, "unexpected additional property \"extra\"") != null);

    // Enum violation
    const bad_enum = try eval(a, .{
        .node_id = "check",
        .with = schema_cfg,
        .inputs = &.{.{ .node = "src", .output = "{\"verdict\":\"maybe\",\"items\":[{\"id\":\"c1\",\"score\":0.5}]}" }},
    });
    try testing.expect(bad_enum.failure != null);
    try testing.expect(std.mem.indexOf(u8, bad_enum.failure.?, "schema violation at \"/verdict\": value is not in allowed enum") != null);
}
