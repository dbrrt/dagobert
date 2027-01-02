//! Writes logfmt lines. Safe for concurrent use.

const std = @import("std");
const Io = std.Io;

const Logger = @This();

/// Null discards everything.
writer: ?*Io.Writer,
mutex: Io.Mutex = .init,

pub const discard: Logger = .{ .writer = null };

pub const Level = enum { INFO, WARN, ERROR };

/// `fields` is a struct whose field names become keys. Strings are quoted when
/// needed, so a logged value cannot forge other fields or lines.
pub fn log(l: *Logger, io: Io, level: Level, message: []const u8, fields: anytype) void {
    const w = l.writer orelse return;
    // A log line must not swallow the cancelation meant for its caller.
    const protection = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(protection);
    l.mutex.lockUncancelable(io);
    defer l.mutex.unlock(io);
    // There is nowhere left to report a failure to log.
    writeLine(w, Io.Timestamp.now(io, .real), level, message, fields) catch {};
}

fn writeLine(w: *Io.Writer, now: Io.Timestamp, level: Level, message: []const u8, fields: anytype) !void {
    const ms: u64 = @intCast(@max(0, now.toMilliseconds()));
    const seconds: std.time.epoch.EpochSeconds = .{ .secs = ms / 1000 };
    const date = seconds.getEpochDay().calculateYearDay();
    const month_day = date.calculateMonthDay();
    const time = seconds.getDaySeconds();
    try w.print("time={d:0>4}-{d:0>2}-{d:0>2}T{d:0>2}:{d:0>2}:{d:0>2}.{d:0>3}Z level={t} msg=", .{
        date.year,              month_day.month.numeric(), month_day.day_index + 1,
        time.getHoursIntoDay(), time.getMinutesIntoHour(), time.getSecondsIntoMinute(),
        ms % 1000,              level,
    });
    try writeString(w, message);
    inline for (@typeInfo(@TypeOf(fields)).@"struct".fields) |field| {
        try w.writeAll(" " ++ field.name ++ "=");
        const value = @field(fields, field.name);
        if (field.type == Io.Duration)
            try w.print("{f}", .{value})
        else if (field.type == bool)
            try w.writeAll(if (value) "true" else "false")
        else if (@typeInfo(field.type) == .int or @typeInfo(field.type) == .comptime_int)
            try w.print("{d}", .{value})
        else
            try writeString(w, value);
    }
    try w.writeByte('\n');
    try w.flush();
}

fn writeString(w: *Io.Writer, string: []const u8) !void {
    const bare = string.len > 0 and for (string) |char| {
        if (char <= ' ' or char >= 0x7f or char == '"' or char == '=' or char == '\\') break false;
    } else true;
    if (bare) return w.writeAll(string);
    try w.writeByte('"');
    try std.zig.stringEscape(string, w);
    try w.writeByte('"');
}

test "quotes values" {
    var buffer: [256]u8 = undefined;
    var w: Io.Writer = .fixed(&buffer);
    try writeLine(&w, .fromNanoseconds(1_700_000_000_123 * std.time.ns_per_ms), .ERROR, "node failed", .{
        .node = @as([]const u8, "a"),
        .duration = Io.Duration.fromMilliseconds(5),
        .auth = true,
        .@"error" = @as([]const u8, "x\nlevel=INFO \"y\""),
    });
    try std.testing.expectEqualStrings(
        \\time=2023-11-14T22:13:20.123Z level=ERROR msg="node failed" node=a duration=5ms auth=true error="x\nlevel=INFO \"y\""
    ++ "\n", w.buffered());
}
