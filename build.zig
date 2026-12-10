const std = @import("std");
const Translator = @import("translate_c").Translator;

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    // --- release: read from RELEASE file ---
    // The configure step runs in its own process and caches its result. A file
    // it reads, or a command it runs, is invisible to that cache unless the
    // script declares it; otherwise a new RELEASE or branch reuses the old
    // options.
    b.dependOnFileContents(b.path("RELEASE"));
    const release_number: u32 = blk: {
        const io = b.graph.io;
        const content = b.root.root_dir.handle.readFileAlloc(io, "RELEASE", b.allocator, .limited(16)) catch break :blk 0;
        defer b.allocator.free(content);
        const n = std.fmt.parseInt(u32, std.mem.trim(u8, content, " \n\r\t"), 10) catch break :blk 0;
        break :blk n;
    };

    // --- git_branch: branch name at build time, falls back to "unknown" ---
    // `.git/HEAD` names the branch, so it is the input to declare. In a git
    // worktree `.git` is a file and HEAD lives elsewhere, and without a
    // checkout there is no HEAD: then the configuration is not cached at all.
    if (b.root.root_dir.handle.statFile(b.graph.io, ".git/HEAD", .{})) |_|
        b.dependOnFileContents(b.path(".git/HEAD"))
    else |_|
        b.graph.poisonCache();
    const git_branch: []const u8 = blk: {
        const result = std.process.run(b.allocator, b.graph.io, .{
            .argv = &.{ "git", "rev-parse", "--abbrev-ref", "HEAD" },
            .cwd = .{ .path = b.root.root_dir.path orelse "." },
        }) catch break :blk "unknown";
        const trimmed = std.mem.trim(u8, result.stdout, " \n\r\t");
        if (trimmed.len == 0) break :blk "unknown";
        break :blk trimmed;
    };

    const options = b.addOptions();
    options.addOption(u32, "release", release_number);
    options.addOption([]const u8, "git_branch", git_branch);

    // --- ThreadSanitizer option ---
    // Enable with: zig build -Dsanitize-thread
    // Requires the LLVM backend: Zig's self-hosted backend silently accepts
    // -fsanitize-thread but emits no instrumentation, so the exe step forces
    // use_llvm when the option is set.
    const sanitize_thread: ?bool = b.option(bool, "sanitize-thread", "Enable ThreadSanitizer (TSan); forces LLVM backend");

    // Shared C-header translation base (aro-based translate-c package).
    // Replaces the removed @cImport builtin; the same package translates
    // ziglua's Lua headers. sqlite3.h -> a "c" module imported by the
    // SQLite-using Zig modules; sqlite3.c is still compiled/linked separately.
    const translate_c_dep = b.dependency("translate_c", .{});
    const sqlite_translated: Translator = .init(translate_c_dep, .{
        .c_source_file = b.path("vendor/sqlite3.h"),
        .target = target,
        .optimize = optimize,
        .link_system_libs = &.{},
    });
    const sqlite_mod = sqlite_translated.mod;

    // --- ziglua dependency ---
    const ziglua_dep = b.dependency("ziglua", .{
        .target = target,
        .optimize = optimize,
        .lang = .lua55,
    });
    const ziglua_mod = ziglua_dep.module("zlua");

    // --- SQLite compile flags ---
    // SQLITE_THREADSAFE=1 (serialized): multi-thread mode (2) raced in
    // sqlite3_initialize when workers opened their connections at the same
    // time, and crashed. -fno-sanitize=thread keeps the SQLite C code out of
    // TSan instrumentation, so TSan reports races in zora's own code only.
    // The flag is a no-op when TSan is not enabled.
    const sqlite_flags: []const []const u8 = &.{
        "-DSQLITE_THREADSAFE=1",
        "-DSQLITE_DEFAULT_WAL_SYNCHRONOUS=1",
        "-fno-sanitize=undefined",
        "-fno-sanitize=thread",
        "-fno-omit-frame-pointer",
    };

    // --- root module for executable ---
    const exe_mod = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
        .sanitize_thread = sanitize_thread,
        .link_libc = true,
    });
    exe_mod.addOptions("build_options", options);
    exe_mod.addImport("ziglua", ziglua_mod);
    addSqlite(b, exe_mod, sqlite_mod, sqlite_flags);

    const exe = b.addExecutable(.{
        .name = "zora",
        .root_module = exe_mod,
    });

    // TSan needs the LLVM backend, in debug builds too.
    if (sanitize_thread != null) exe.use_llvm = true;

    b.installArtifact(exe);

    // --- run step ---
    const run_cmd = b.addRunArtifact(exe);
    run_cmd.step.dependOn(b.getInstallStep());
    run_cmd.addPassthruArgs();
    const run_step = b.step("run", "Run zora");
    run_step.dependOn(&run_cmd.step);

    // --- zora-migrate executable ---
    // Standalone v1 -> v2 database migration tool. Links the same SQLite C
    // source as the server and imports state_store; it needs neither ziglua nor
    // build_options (no version banner).
    const migrate_mod = b.createModule(.{
        .root_source_file = b.path("src/migrate.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    addSqlite(b, migrate_mod, sqlite_mod, sqlite_flags);

    const migrate_exe = b.addExecutable(.{
        .name = "zora-migrate",
        .root_module = migrate_mod,
    });
    b.installArtifact(migrate_exe);

    const migrate_run = b.addRunArtifact(migrate_exe);
    migrate_run.step.dependOn(b.getInstallStep());
    migrate_run.addPassthruArgs();
    const migrate_step = b.step("migrate", "Run the v1 -> v2 state database migration tool");
    migrate_step.dependOn(&migrate_run.step);

    // --- zora-check executable ---
    // Standalone rules checker: it runs a rules file through the worker's
    // engine and loader with `bot.*` stubbed. It takes the same ziglua and
    // SQLite wiring as the server module, because lua_api imports
    // state_store, but no `build_options`.
    const check_mod = b.createModule(.{
        .root_source_file = b.path("src/check.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    check_mod.addImport("ziglua", ziglua_mod);
    addSqlite(b, check_mod, sqlite_mod, sqlite_flags);

    const check_exe = b.addExecutable(.{
        .name = "zora-check",
        .root_module = check_mod,
    });
    b.installArtifact(check_exe);

    const check_run = b.addRunArtifact(check_exe);
    check_run.step.dependOn(b.getInstallStep());
    check_run.addPassthruArgs();
    const check_step = b.step("zora-check", "Check a rules file the way a worker loads it");
    check_step.dependOn(&check_run.step);

    // --- test step ---
    const test_step = b.step("test", "Run all tests");

    const src_files = [_][]const u8{
        "src/rt.zig",
        "src/latch.zig",
        "src/types.zig",
        "src/metrics.zig",
        "src/config.zig",
        "src/queue.zig",
        "src/io_pool.zig",
        "src/serializer.zig",
        "src/state_crypto.zig",
        "src/state_store.zig",
        "src/tg_schema.zig",
        "src/lua_engine.zig",
        "src/lua_api.zig",
        "src/rules_snapshot.zig",
        "src/watcher.zig",
        "src/worker.zig",
        "src/delay.zig",
        "src/scheduler.zig",
        "src/dispatcher.zig",
        "src/server.zig",
        "src/metrics_server.zig",
        "src/main.zig",
        "src/migrate.zig",
        "src/check.zig",
    };

    for (src_files) |src| {
        const test_mod = b.createModule(.{
            .root_source_file = b.path(src),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        });
        test_mod.addOptions("build_options", options);
        test_mod.addImport("ziglua", ziglua_mod);
        addSqlite(b, test_mod, sqlite_mod, sqlite_flags);

        // A test binary also collects the tests of every file its root
        // imports, so without a filter main.zig alone would rerun most of the
        // suite. The filter keeps each binary to its own file's tests
        // ("<stem>.test."), so `zig build test` runs every test once.
        const base = std.fs.path.stem(src);
        const unit_tests = b.addTest(.{
            .root_module = test_mod,
            .filters = &.{b.fmt("{s}.test.", .{base})},
        });

        const run_tests = b.addRunArtifact(unit_tests);
        test_step.dependOn(&run_tests.step);

        // Per-module step: "test-<basename>" (e.g. src/types.zig -> test-types).
        // Runs one module's tests alone.
        const step_name = b.fmt("test-{s}", .{base});
        const mod_step = b.step(step_name, b.fmt("Run {s} tests", .{src}));
        mod_step.dependOn(&run_tests.step);
    }
}

/// Give `mod` SQLite: the translated header as the `c` import, and the
/// vendored amalgamation compiled with `flags`.
fn addSqlite(b: *std.Build, mod: *std.Build.Module, sqlite_mod: *std.Build.Module, flags: []const []const u8) void {
    mod.addImport("c", sqlite_mod);
    mod.addCSourceFile(.{
        .file = b.path("vendor/sqlite3.c"),
        .flags = flags,
    });
    mod.addIncludePath(b.path("vendor"));
}
