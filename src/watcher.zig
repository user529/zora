//! watcher.zig — file watcher on inotify, for Linux and FreeBSD 15+.
//!
//! The generic primitive (`WatchTarget`, `watchInotify`) fires caller-supplied
//! callbacks when a file changes, is replaced, or is removed; tg_schema.zig
//! reuses it to watch the API schema.  The rules watcher on top
//! (`watcherThread`) publishes rules.lua into a `RulesSlot`
//! (rules_snapshot.zig) on every write, so workers reload it.
//!
//! Public API:
//!   WatchTarget             — a path plus on_write / on_delete callbacks.
//!   watchInotify(target)    — watch the file's directory; returns only if
//!                             setup fails.
//!                             Reacts to CLOSE_WRITE | MOVED_TO (write) and
//!                             DELETE | MOVED_FROM (delete).
//!   watcherThread(slot)     — entry point for the dedicated rules watcher
//!                             thread.
//!
//! The one machine-dependent check is the compile-time gate below the
//! inotify definitions: it accepts Linux and FreeBSD 15+ and rejects every
//! other target.

const std     = @import("std");
const builtin = @import("builtin");
const rt      = @import("rt.zig");

const rules_snapshot = @import("rules_snapshot.zig");
const RulesSlot = rules_snapshot.RulesSlot;

const log = std.log.scoped(.reload);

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

/// Run the file watcher that publishes the rules file into `slot`. Never
/// returns under normal operation. Intended to be run as a dedicated
/// `std.Thread`. `slot` must outlive the thread, which runs detached: main
/// keeps it in a module global.
pub fn watcherThread(slot: *RulesSlot) void {
    watchInotify(rulesTarget(slot));
}

// ---------------------------------------------------------------------------
// Signal
// ---------------------------------------------------------------------------

// Callbacks for the rules watcher — `context` is the `RulesSlot`.

fn publishRules(context: *anyopaque) void {
    const slot: *RulesSlot = @alignCast(@ptrCast(context));
    const p = slot.refresh() orelse return;
    log.info("rules.lua changed: {f} -> {f} — workers will reload", .{ rules_snapshot.orNone(p.old), p.new });
}

fn logRulesDeleted(context: *anyopaque) void {
    _ = context;
    log.warn("rules file deleted — workers will continue with current rules", .{});
}

/// Watch target for the rules file. A write publishes a new snapshot when
/// the bytes changed; a delete only logs a warning, and workers keep the
/// rules they have.
fn rulesTarget(slot: *RulesSlot) WatchTarget {
    return .{
        .path = slot.path,
        .context = slot,
        .on_write = publishRules,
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

// Valid Lua snippets used across watcher tests. Their bytes differ, so
// each write publishes a new snapshot rather than an unchanged one.
const LUA_V0 = "-- rules v0";
const LUA_V1 = "-- rules v1";
const LUA_V2 = "-- rules v2";

test "rulesTarget publishes on write; a delete keeps the snapshot" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes + 16]u8 = undefined;
    var slot = try RulesSlot.init(testing.allocator, testing.io, try test_util.tmpDbPath(&tmp, "rules.lua", &buf));
    defer slot.deinit();

    const t = rulesTarget(&slot);
    try testing.expect(t.on_delete != null);
    try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = LUA_V0 });
    t.on_write(t.context);
    t.on_delete.?(t.context);
    try testing.expectEqual(@as(u64, 1), slot.version.load(.acquire));
    try testing.expectEqualStrings(LUA_V0, slot.bytes.?);
}

/// Start a detached inotify watcher on a slot for `rules.lua` in `tmp`, and
/// give the watch `settle_ms` to be established before the caller changes the
/// file. The slot comes from `page_allocator` and is never freed: the
/// detached watcher keeps a pointer to it after the test returns.
fn spawnSlotWatcher(tmp: *const testing.TmpDir, settle_ms: u64) !*RulesSlot {
    const buf = try std.heap.page_allocator.alloc(u8, std.fs.max_path_bytes + 16);
    const slot = try std.heap.page_allocator.create(RulesSlot);
    slot.* = try RulesSlot.init(std.heap.page_allocator, testing.io, try test_util.tmpDbPath(tmp, "rules.lua", buf));
    const t = try std.Thread.spawn(.{}, struct {
        fn run(s: *RulesSlot) void { watchInotify(rulesTarget(s)); }
    }.run, .{slot});
    t.detach();
    rt.sleepNs(rt.io(), settle_ms * std.time.ns_per_ms);
    return slot;
}

/// 1 once `slot` holds `LUA_V0`, else 0: a count for test_util.waitAtLeast().
fn holdsV0(slot: *RulesSlot) usize {
    const snap = (slot.snapshot() catch return 0) orelse return 0;
    defer slot.gpa.free(snap.bytes);
    return if (std.mem.eql(u8, snap.bytes, LUA_V0)) 1 else 0;
}

test "inotify: 3 writes 200ms apart (CLOSE_WRITE) → the last one is published within 2s" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = LUA_V0 });
    const slot = try spawnSlotWatcher(&tmp, 20);

    // The slot starts empty, so only a write event can fill it. A watcher
    // delayed past a later write reads that write's bytes, and the next
    // event finds them unchanged: the test checks the outcome, the last
    // bytes published, not the number of versions.
    const versions = [_][]const u8{ LUA_V1, LUA_V2, LUA_V0 };
    for (versions, 0..) |ver, n| {
        try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = ver });
        if (n < 2) rt.sleepNs(rt.io(), 200 * std.time.ns_per_ms);
    }

    try testing.expect(test_util.waitAtLeast(slot, holdsV0, 1, 2000));
}

test "atomic rename (tmp → rules.lua) → version bumped within 2000ms" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = LUA_V0 });
    // De-flake: under parallel-suite load, inotify MOVED_TO delivery races
    // OS scheduling. Give the watch a full 50 ms to be established before the
    // rename, and poll the version over a 2000 ms window (matching the
    // CLOSE_WRITE test's tolerance) rather than a single short wait.
    const slot = try spawnSlotWatcher(&tmp, 50);

    // Atomic write: write to tmp then rename.
    try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua.tmp", .data = LUA_V1 });
    try tmp.dir.rename("rules.lua.tmp", tmp.dir, "rules.lua", testing.io);

    try testing.expect(test_util.waitAtLeast(&slot.version, test_util.atomicCount, 1, 2000));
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
