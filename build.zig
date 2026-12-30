const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const test_filters = b.option([]const []const u8, "test-filter", "Only run tests whose name contains this") orelse &.{};

    // Public standalone library module for Zig consumers.
    const lib_mod = createDagobertModule(b, "src/root.zig", target, optimize, false);
    _ = b.addModule("dagobert", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{.{ .name = "libyaml", .module = lib_mod.import_table.get("libyaml").? }},
    });

    const exe = b.addExecutable(.{
        .name = "dagobert",
        .root_module = createDagobertModule(b, "src/main.zig", target, optimize, false),
    });
    b.installArtifact(exe);

    const run = b.addRunArtifact(exe);
    if (b.args) |args| run.addArgs(args);
    b.step("run", "Run dagobert; pass arguments after --").dependOn(&run.step);

    // Standalone browser/worker WebAssembly reactor module (`dagobert.wasm`).
    const wasm_target = b.resolveTargetQuery(.{
        .cpu_arch = .wasm32,
        .os_tag = .wasi,
    });
    const wasm_optimize: std.builtin.OptimizeMode = if (optimize == .Debug) .ReleaseSmall else optimize;
    const wasm_exe = b.addExecutable(.{
        .name = "dagobert",
        .root_module = createDagobertModule(b, "src/wasm.zig", wasm_target, wasm_optimize, false),
    });
    wasm_exe.entry = .disabled;
    wasm_exe.rdynamic = true;
    wasm_exe.wasi_exec_model = .reactor;
    const install_wasm = b.addInstallArtifact(wasm_exe, .{});
    b.step("wasm", "Build standalone dagobert.wasm for browsers and Web Workers").dependOn(&install_wasm.step);

    // Tests always run under ThreadSanitizer, as the constitution requires.
    const tests = b.addTest(.{
        .root_module = createDagobertModule(b, "src/main.zig", target, optimize, true),
        .filters = test_filters,
        // Zig's own x86_64 backend ignores sanitize_thread and would miss races.
        .use_llvm = true,
    });
    const run_tests = b.addRunArtifact(tests);
    if (b.graph.host.result.os.tag == .macos and target.result.os.tag == .macos) {
        // Newer macOS dyld layouts require Apple's system TSan runtime dylib.
        var code: u8 = 0;
        if (b.runAllowFail(&.{ "clang", "-print-runtime-dir" }, &code, .ignore)) |out| {
            const dir = std.mem.trim(u8, out, &std.ascii.whitespace);
            if (dir.len > 0) run_tests.setEnvironmentVariable("DYLD_LIBRARY_PATH", dir);
        } else |_| {}
    }
    b.step("test", "Run the tests under ThreadSanitizer").dependOn(&run_tests.step);
}

fn createDagobertModule(
    b: *std.Build,
    root_path: []const u8,
    target: std.Build.ResolvedTarget,
    optimize: std.builtin.OptimizeMode,
    sanitize_thread: bool,
) *std.Build.Module {
    const module = b.createModule(.{
        .root_source_file = b.path(root_path),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
        .sanitize_thread = sanitize_thread,
    });

    // libyaml is compiled in, so native and WASM artifacts have no external dependency.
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
