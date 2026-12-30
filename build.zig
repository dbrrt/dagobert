const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const test_filters = b.option([]const []const u8, "test-filter", "Only run tests whose name contains this") orelse &.{};

    const exe = b.addExecutable(.{
        .name = "dagobert",
        .root_module = rootModule(b, target, optimize, false),
    });
    b.installArtifact(exe);

    const run = b.addRunArtifact(exe);
    if (b.args) |args| run.addArgs(args);
    b.step("run", "Run dagobert; pass arguments after --").dependOn(&run.step);

    // Tests always run under ThreadSanitizer, as the constitution requires.
    const tests = b.addTest(.{
        .root_module = rootModule(b, target, optimize, true),
        .filters = test_filters,
        // Zig's own x86_64 backend ignores sanitize_thread and would miss races.
        .use_llvm = true,
    });
    b.step("test", "Run the tests under ThreadSanitizer").dependOn(&b.addRunArtifact(tests).step);
}

fn rootModule(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.builtin.OptimizeMode,
    sanitize_thread: bool,
) *std.Build.Module {
    const module = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
        .sanitize_thread = sanitize_thread,
    });

    // libyaml is compiled in, so the binary has no runtime dependency on it.
    const libyaml = b.dependency("libyaml", .{});
    const header = b.addTranslateC(.{
        .root_source_file = libyaml.path("include/yaml.h"),
        .target = target,
        .optimize = optimize,
    });
    module.addImport("libyaml", header.createModule());
    module.addIncludePath(libyaml.path("include"));
    module.addCSourceFiles(.{
        .root = libyaml.path("src"),
        .files = &.{ "api.c", "parser.c", "reader.c", "scanner.c" },
        .flags = &.{
            "-DYAML_DECLARE_STATIC",
            "-DYAML_VERSION_MAJOR=0",
            "-DYAML_VERSION_MINOR=2",
            "-DYAML_VERSION_PATCH=7",
            "-DYAML_VERSION_STRING=\"0.2.7\"",
        },
    });
    return module;
}
