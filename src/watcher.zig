//! watcher.zig — file watcher on inotify, for Linux and FreeBSD 15+.
//!
//! The generic primitive (`WatchTarget`, `watchInotify`) fires caller-supplied
//! callbacks when a file changes, is replaced, or is removed; tg_schema.zig
//! reuses it to watch the API schema.  The rules-reload helpers on top
//! (`reload_version`, `WatcherArgs`, `watcherThread`) bump a global counter so
//! workers reload rules.lua.
//!
//! Public API:
//!   WatchTarget             — a path plus on_write / on_delete callbacks.
//!   watchInotify(target)    — watch the file's directory; returns only if
//!                             setup fails.
//!                             Reacts to CLOSE_WRITE | MOVED_TO (write) and
//!                             DELETE | MOVED_FROM (delete).
//!   reload_version          — global atomic u64, starts at 0.
//!   WatcherArgs             — arguments for watcherThread.
//!   watcherThread(args)     — entry point for the dedicated rules watcher
//!                             thread.
//!
//! The one machine-dependent check is the compile-time gate below the
//! inotify definitions: it accepts Linux and FreeBSD 15+ and rejects every
//! other target.
//!
//! Workers read reload_version with .acquire; the watcher bumps it with
//! .release.

const std     = @import("std");
const builtin = @import("builtin");
const rt      = @import("rt.zig");

const log = std.log.scoped(.reload);

// ---------------------------------------------------------------------------
// Public: global reload counter
// ---------------------------------------------------------------------------

/// Monotonically increasing counter.  Workers keep a local copy and reload
/// their Lua state whenever this value is ahead.
pub var reload_version = std.atomic.Value(u64).init(0);

// ---------------------------------------------------------------------------
// Public: watcher thread arguments
// ---------------------------------------------------------------------------

pub const WatcherArgs = struct {
    /// Path to the Lua rules file to watch. Owned by the watcher thread, which
    /// frees it with `allocator` if it returns. The caller allocates it before
    /// the spawn: the thread runs detached and may outlive the caller's copy,
    /// so it must never read memory the caller frees.
    rules_path: []const u8,
    /// Allocator that owns `rules_path`.
    /// Must remain valid for the lifetime of the watcher thread.
    allocator: std.mem.Allocator,
};

// ---------------------------------------------------------------------------
// Public: generic watch target — a path plus change callbacks.
//
// `on_write` fires on a content change (CLOSE_WRITE / MOVED_TO). `on_delete`,
// if set, fires when the file is removed or renamed away (DELETE /
// MOVED_FROM).
// `context` is passed opaquely to both — the caller casts it back.
// ---------------------------------------------------------------------------

pub const WatchTarget = struct {
    path: []const u8,
    context: *anyopaque,
    on_write: *const fn (*anyopaque) void,
    on_delete: ?*const fn (*anyopaque) void = null,
};

// ---------------------------------------------------------------------------
// Public: watcher thread entry point
// ---------------------------------------------------------------------------

/// Run the file watcher for the path in `args.rules_path`, taking ownership
/// of it.  Never returns under normal operation.  Intended to be run as a
/// dedicated `std.Thread`.
pub fn watcherThread(args: WatcherArgs) void {
    // Runs only if `watchInotify` fails to set up the watch: a read error
    // after setup aborts the process instead of returning.
    defer args.allocator.free(args.rules_path);
    watchInotify(rulesTarget(args.rules_path, &reload_version));
}

// ---------------------------------------------------------------------------
// Signal
// ---------------------------------------------------------------------------

// Callbacks for the rules watcher — `context` is the reload_version counter.

fn bumpReloadCounter(context: *anyopaque) void {
    const counter: *std.atomic.Value(u64) = @alignCast(@ptrCast(context));
    _ = counter.fetchAdd(1, .release);
    log.info("rules.lua changed — workers will reload", .{});
}

fn logRulesDeleted(context: *anyopaque) void {
    _ = context;
    log.warn("rules file deleted — workers will continue with current rules", .{});
}

/// Watch target for the rules file. A write bumps `counter`; a delete only
/// logs a warning, and workers keep the rules they have.
fn rulesTarget(path: []const u8, counter: *std.atomic.Value(u64)) WatchTarget {
    return .{
        .path = path,
        .context = counter,
        .on_write = bumpReloadCounter,
        .on_delete = logRulesDeleted,
    };
}

// ---------------------------------------------------------------------------
// inotify definitions shared by both kernels
//
// The event bits and the event record are identical in Linux <sys/inotify.h>
// and FreeBSD 15 <sys/inotify.h>. IN_CLOEXEC is O_CLOEXEC on both.
// ---------------------------------------------------------------------------

const IN = struct {
    const CLOEXEC: u32 = @bitCast(std.c.O{ .CLOEXEC = true });
    const CLOSE_WRITE: u32 = 0x8;
    const MOVED_FROM: u32 = 0x40;
    const MOVED_TO: u32 = 0x80;
    const DELETE: u32 = 0x200;
    const Q_OVERFLOW: u32 = 0x4000;
};

/// Header of one record read from an inotify descriptor; `len` bytes of
/// NUL-padded name follow it.
const Event = extern struct { wd: i32, mask: u32, cookie: u32, len: u32 };

// ---------------------------------------------------------------------------
// Machine-dependent gate: the only OS check in this file.
//
// FreeBSD added inotify(2) in 15.0. A build for an older FreeBSD target
// would fail at link time on an undefined `inotify_add_watch`; the gate
// stops it at compile time and names the target to use. Other systems
// have no inotify and are rejected outright.
// ---------------------------------------------------------------------------

comptime {
    switch (builtin.target.os.tag) {
        .linux => {},
        .freebsd => if (builtin.target.os.version_range.semver.min.major < 15)
            @compileError("watcher: FreeBSD 15 or later required (native inotify)"),
        else => @compileError("watcher: unsupported OS (Linux and FreeBSD 15+ only)"),
    }
}

// ---------------------------------------------------------------------------
// inotify
// ---------------------------------------------------------------------------

/// Generic inotify watcher. Watches the parent directory and filters by
/// basename, so it survives delete + recreate and rename-into-place.
/// Returns only if setup fails; the cause is logged. A read error after
/// setup aborts the process.
pub fn watchInotify(t: WatchTarget) void {
    const dir_path = std.fs.path.dirname(t.path) orelse ".";
    const basename = std.fs.path.basename(t.path);

    const ifd = std.c.inotify_init1(IN.CLOEXEC);
    switch (std.c.errno(ifd)) {
        .SUCCESS => {},
        else => |e| {
            log.err("inotify_init1: {s}", .{@tagName(e)});
            return;
        },
    }
    defer _ = std.c.close(ifd);

    // inotify_add_watch needs a null-terminated path.
    var dirz_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dirz = std.mem.printSentinel(&dirz_buf, "{s}", .{dir_path}, 0) catch {
        log.err("inotify watch path too long: '{s}'", .{dir_path});
        return;
    };
    const add_rc = std.c.inotify_add_watch(
        ifd,
        dirz.ptr,
        IN.CLOSE_WRITE | IN.MOVED_TO | IN.DELETE | IN.MOVED_FROM,
    );
    switch (std.c.errno(add_rc)) {
        .SUCCESS => {},
        else => |e| {
            log.err("inotify_add_watch '{s}': {s}", .{ dir_path, @tagName(e) });
            return;
        },
    }

    var buf: [4096]u8 align(@alignOf(Event)) = undefined;
    while (true) {
        const n = std.posix.read(ifd, &buf) catch |err| {
            if (err == error.Interrupted) continue;
            log.err("inotify read: {s} — hot-reload permanently disabled, aborting", .{@errorName(err)});
            std.process.abort();
        };
        const ev_hdr = @sizeOf(Event);
        var offset: usize = 0;
        while (offset + ev_hdr <= n) {
            const ev: *const Event = @alignCast(@ptrCast(&buf[offset]));
            const event_total = ev_hdr + ev.len;
            if (ev.len > 0) {
                const name_bytes = buf[offset + ev_hdr .. offset + event_total];
                const name = std.mem.sliceTo(name_bytes, 0);
                if (std.mem.eql(u8, name, basename)) {
                    if (ev.mask & (IN.DELETE | IN.MOVED_FROM) != 0) {
                        if (t.on_delete) |d| d(t.context);
                    } else if (ev.mask & (IN.CLOSE_WRITE | IN.MOVED_TO) != 0) {
                        t.on_write(t.context);
                    }
                }
            } else if (ev.mask & IN.Q_OVERFLOW != 0) {
                log.warn("inotify: event queue overflowed — some change events may have been missed for '{s}'", .{t.path});
            }
            offset += event_total;
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;
const test_util = @import("test_util.zig");

// Valid Lua snippets used across watcher tests.
// Each "version" is syntactically distinct so writing v1 after v0 always
// changes the file's mtime.
const LUA_V0 = "-- rules v0";
const LUA_V1 = "-- rules v1";
const LUA_V2 = "-- rules v2";

test "rulesTarget bumps the reload counter on write and handles delete" {
    var counter = std.atomic.Value(u64).init(0);
    const t = rulesTarget("rules.lua", &counter);
    try testing.expect(t.on_delete != null);
    t.on_write(t.context);
    try testing.expectEqual(@as(u64, 1), counter.load(.acquire));
    t.on_delete.?(t.context);
    try testing.expectEqual(@as(u64, 1), counter.load(.acquire));
}

test "inotify: 3 writes 200ms apart (CLOSE_WRITE) → counter >= 3 within 2s" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = LUA_V0 });
    }

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path_len = try tmp.dir.realPathFile(testing.io, "rules.lua", &path_buf);
    const path = path_buf[0..path_len];

    var counter = std.atomic.Value(u64).init(0);

    const Ctx = struct {
        path: []const u8,
        ctr:  *std.atomic.Value(u64),
    };
    const ctx = Ctx{ .path = path, .ctr = &counter };
    const t = try std.Thread.spawn(.{}, struct {
        fn run(c: Ctx) void { watchInotify(rulesTarget(c.path, c.ctr)); }
    }.run, .{ctx});
    t.detach();

    rt.sleepNs(rt.io(), 20 * std.time.ns_per_ms);

    const versions = [_][]const u8{ LUA_V1, LUA_V2, LUA_V0 };
    for (versions, 0..) |ver, n| {
        try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = ver });
        if (n < 2) rt.sleepNs(rt.io(), 200 * std.time.ns_per_ms);
    }

    try testing.expect(test_util.waitAtLeast(&counter, test_util.atomicCount, 3, 2000));
}

test "atomic rename (tmp → rules.lua) → counter incremented within 2000ms" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = LUA_V0 });
    }

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path_len = try tmp.dir.realPathFile(testing.io, "rules.lua", &path_buf);
    const path = path_buf[0..path_len];

    var counter = std.atomic.Value(u64).init(0);

    const Ctx = struct {
        path: []const u8,
        ctr:  *std.atomic.Value(u64),
    };
    const ctx = Ctx{ .path = path, .ctr = &counter };
    const t = try std.Thread.spawn(.{}, struct {
        fn run(c: Ctx) void { watchInotify(rulesTarget(c.path, c.ctr)); }
    }.run, .{ctx});
    t.detach();

    // De-flake: under parallel-suite load, inotify MOVED_TO delivery races
    // OS scheduling. Give the watch a full 50 ms to be established before the
    // rename, and poll the counter over a 2000 ms window (matching the
    // CLOSE_WRITE test's tolerance) rather than a single short wait.
    rt.sleepNs(rt.io(), 50 * std.time.ns_per_ms);

    // Atomic write: write to tmp then rename.
    {
        try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua.tmp", .data = LUA_V1 });
    }
    try tmp.dir.rename("rules.lua.tmp", tmp.dir, "rules.lua", testing.io);

    try testing.expect(test_util.waitAtLeast(&counter, test_util.atomicCount, 1, 2000));
}

test "file deletion fires the on_delete callback exactly once" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = LUA_V0 });
    }

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path_len = try tmp.dir.realPathFile(testing.io, "rules.lua", &path_buf);
    const path = path_buf[0..path_len];

    // Drive watchInotify directly to register an on_delete handler —
    // the production WatchTarget already exposes one; this asserts it fires.
    // Both callbacks share one opaque context (a Counters struct), so a delete
    // and a write land in distinct fields and cannot be confused.
    const Counters = struct {
        deletes: std.atomic.Value(u64) = .init(0),
        writes:  std.atomic.Value(u64) = .init(0),

        fn onDelete(context: *anyopaque) void {
            const c: *@This() = @alignCast(@ptrCast(context));
            _ = c.deletes.fetchAdd(1, .release);
        }
        fn onWrite(context: *anyopaque) void {
            const c: *@This() = @alignCast(@ptrCast(context));
            _ = c.writes.fetchAdd(1, .release);
        }
    };
    var counters = Counters{};

    const Ctx = struct {
        path: []const u8,
        cnt:  *Counters,
    };
    const ctx = Ctx{ .path = path, .cnt = &counters };
    const t = try std.Thread.spawn(.{}, struct {
        fn run(c: Ctx) void {
            watchInotify(.{
                .path      = c.path,
                .context   = c.cnt,
                .on_write  = Counters.onWrite,
                .on_delete = Counters.onDelete,
            });
        }
    }.run, .{ctx});
    t.detach();

    // Establish the watch before mutating the file.
    rt.sleepNs(rt.io(), 50 * std.time.ns_per_ms);

    // Delete the file → on_delete must fire once.
    try tmp.dir.deleteFile(testing.io, "rules.lua");

    try testing.expect(test_util.waitAtLeast(&counters.deletes, test_util.atomicCount, 1, 2000));

    // No further deletes should arrive from the single removal. Give the
    // watcher a settle window, then confirm the count is still exactly one
    // and that the deletion was not misreported as a write.
    rt.sleepNs(rt.io(), 100 * std.time.ns_per_ms);
    try testing.expectEqual(@as(u64, 1), counters.deletes.load(.acquire));
    try testing.expectEqual(@as(u64, 0), counters.writes.load(.acquire));
}

test "inotify event bits and record layout match the Linux ABI" {
    const L = std.os.linux;
    try testing.expectEqual(L.IN.CLOSE_WRITE, IN.CLOSE_WRITE);
    try testing.expectEqual(L.IN.MOVED_FROM,  IN.MOVED_FROM);
    try testing.expectEqual(L.IN.MOVED_TO,    IN.MOVED_TO);
    try testing.expectEqual(L.IN.DELETE,      IN.DELETE);
    try testing.expectEqual(L.IN.Q_OVERFLOW,  IN.Q_OVERFLOW);
    try testing.expectEqual(L.IN.CLOEXEC,     IN.CLOEXEC);
    try testing.expectEqual(@sizeOf(L.inotify_event), @sizeOf(Event));
    try testing.expectEqual(@offsetOf(L.inotify_event, "mask"), @offsetOf(Event, "mask"));
    try testing.expectEqual(@offsetOf(L.inotify_event, "len"),  @offsetOf(Event, "len"));
}
