//! rules_snapshot.zig — the published rules file: one read, one SHA-256 and
//! one version, shared by every worker.
//!
//! refresh() reads the rules file whole and publishes its bytes with their
//! hash when the content changed. main calls it once at startup, the rules
//! watcher (watcher.zig) on every write event. A worker copies the current
//! snapshot under the slot's mutex and loads its copy, so all workers load
//! the same bytes for one version.
//!
//! Public API:
//!   MAX_RULES_BYTES   — largest rules file a slot accepts (1 MiB).
//!   RulesId           — a published version and its hash; prints as
//!                       `v3 sha256:4f1c2a9e7b0d`.
//!   orNone(id)        — an optional id for `{f}`: the id, or `none`.
//!   orHash(id)        — the hash alone: `sha256:4f1c2a9e7b0d`, or `none`.
//!   Read, readHashed  — a rules file read whole with its SHA-256; shared
//!                       by refresh() and zora-check, so both name a file
//!                       by the same hash.
//!   Snapshot          — a copy of the current snapshot: id and bytes.
//!   Published         — what refresh() replaced and what it published.
//!   RulesSlot         — the current snapshot: refresh() reads and
//!                       publishes, snapshot() copies.
//!
//! Workers read `RulesSlot.version` with `.acquire`; refresh() bumps it with
//! `.release` after the new bytes are in place.

const std = @import("std");

const log = std.log.scoped(.rules);

/// Largest rules file a slot accepts. refresh() refuses a larger file with
/// a warning, so it never reads a stray big file into memory whole.
pub const MAX_RULES_BYTES: usize = 1 << 20;

/// Hash bytes shown in logs: 6 bytes, 12 hex characters.
const HASH_SHOWN: usize = 6;

/// One published version of the rules file and the SHA-256 of its bytes.
pub const RulesId = struct {
    version: u64,
    hash: [32]u8,

    /// Prints `v3 sha256:4f1c2a9e7b0d`: the version and the first 12 hex
    /// characters of the hash, the prefix `sha256sum` prints.
    pub fn format(self: RulesId, w: *std.Io.Writer) std.Io.Writer.Error!void {
        try w.print("v{d} {f}", .{ self.version, orHash(self) });
    }
};

fn formatHashOrNone(id: ?RulesId, w: *std.Io.Writer) std.Io.Writer.Error!void {
    const i = id orelse return w.writeAll("none");
    try w.print("sha256:{s}", .{std.fmt.bytesToHex(i.hash[0..HASH_SHOWN], .lower)});
}

/// Format only the hash of `id` with `{f}`: `sha256:4f1c2a9e7b0d`, or `none`.
pub fn orHash(id: ?RulesId) std.fmt.Alt(?RulesId, formatHashOrNone) {
    return .{ .data = id };
}

fn formatOrNone(id: ?RulesId, w: *std.Io.Writer) std.Io.Writer.Error!void {
    if (id) |i| return i.format(w);
    try w.writeAll("none");
}

/// Format `id` with `{f}`, or `none` when there is no snapshot.
pub fn orNone(id: ?RulesId) std.fmt.Alt(?RulesId, formatOrNone) {
    return .{ .data = id };
}

/// A rules file read whole, and the SHA-256 of its bytes.
pub const Read = struct {
    bytes: []u8,
    hash: [32]u8,
};

/// Read the file at `path` whole and hash it. The caller owns `bytes` and
/// frees them with `gpa`. A file over `MAX_RULES_BYTES` fails with
/// `error.StreamTooLong`; other errors are those of the read. Logs nothing:
/// RulesSlot.refresh() and zora-check report the error each in its own way.
pub fn readHashed(io: std.Io, gpa: std.mem.Allocator, path: []const u8) !Read {
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, gpa, .limited(MAX_RULES_BYTES + 1));
    var hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &hash, .{});
    return .{ .bytes = bytes, .hash = hash };
}

/// A copy of the slot's snapshot, taken under its mutex. The caller owns
/// `bytes` and frees it with the slot's `gpa`.
pub const Snapshot = struct {
    id: RulesId,
    bytes: []u8,
};

/// What refresh() published: the snapshot it replaced, if any, and the new one.
pub const Published = struct { old: ?RulesId, new: RulesId };

/// The current rules snapshot, shared by the watcher, which publishes it,
/// and the workers, which copy it. `version` counts publishes, the first
/// included, so a worker that started on an empty slot (version 0) sees
/// the first one as ahead. `bytes` and `hash` change only under `mutex`.
pub const RulesSlot = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    /// The rules file; owned.
    path: [:0]const u8,
    version: std.atomic.Value(u64) = .init(0),
    mutex: std.Io.Mutex = .init,
    bytes: ?[]u8 = null,
    hash: [32]u8 = undefined,

    /// An empty slot (v0) for the file at `path`, which it copies.
    pub fn init(gpa: std.mem.Allocator, io: std.Io, path: []const u8) std.mem.Allocator.Error!RulesSlot {
        return .{ .gpa = gpa, .io = io, .path = try gpa.dupeSentinel(u8, path, 0) };
    }

    /// Free the path and the bytes. Call only when no watcher or worker
    /// uses the slot.
    pub fn deinit(self: *RulesSlot) void {
        if (self.bytes) |b| self.gpa.free(b);
        self.gpa.free(self.path);
    }

    /// The id of the current snapshot, or null. Caller holds `mutex`.
    fn currentId(self: *const RulesSlot) ?RulesId {
        if (self.bytes == null) return null;
        return .{ .version = self.version.load(.monotonic), .hash = self.hash };
    }

    /// Read the file whole and publish it when its hash differs from the
    /// current one. Returns the change, or null when nothing was published:
    /// the file could not be read, is over `MAX_RULES_BYTES`, or holds the
    /// same bytes. Each of those is logged here, and the snapshot stays.
    pub fn refresh(self: *RulesSlot) ?Published {
        const read = readHashed(self.io, self.gpa, self.path) catch |err| {
            self.mutex.lockUncancelable(self.io);
            const keep = self.currentId();
            self.mutex.unlock(self.io);
            if (err == error.StreamTooLong)
                log.warn("rules file '{s}' is over 1 MiB — keeping {f}", .{ self.path, orNone(keep) })
            else
                log.warn("rules file '{s}': {s} — keeping {f}", .{ self.path, @errorName(err), orNone(keep) });
            return null;
        };
        self.mutex.lockUncancelable(self.io);
        const old = self.currentId();
        if (old != null and std.mem.eql(u8, &old.?.hash, &read.hash)) {
            self.mutex.unlock(self.io);
            self.gpa.free(read.bytes);
            log.info("rules.lua unchanged ({f}) — no reload", .{old.?});
            return null;
        }
        const old_bytes = self.bytes;
        self.bytes = read.bytes;
        self.hash = read.hash;
        const version = self.version.fetchAdd(1, .release) + 1;
        self.mutex.unlock(self.io);
        if (old_bytes) |b| self.gpa.free(b);
        return .{ .old = old, .new = .{ .version = version, .hash = read.hash } };
    }

    /// Copy the current snapshot from `gpa`, or return null when nothing was
    /// published yet (the slot is still at v0).
    pub fn snapshot(self: *RulesSlot) std.mem.Allocator.Error!?Snapshot {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const id = self.currentId() orelse return null;
        return .{ .id = id, .bytes = try self.gpa.dupe(u8, self.bytes.?) };
    }
};

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;
const test_util = @import("test_util.zig");

/// A slot on `rules.lua` in `tmp`, which the caller writes. The caller
/// deinits the slot.
fn tmpSlot(tmp: *const testing.TmpDir, buf: []u8) !RulesSlot {
    const path = try test_util.tmpDbPath(tmp, "rules.lua", buf);
    return RulesSlot.init(testing.allocator, testing.io, path);
}

/// Expect the slot at `version`, holding `bytes` and their SHA-256; null
/// `bytes` expects no snapshot.
fn expectSnapshot(slot: *RulesSlot, version: u64, bytes: ?[]const u8) !void {
    try testing.expectEqual(version, slot.version.load(.acquire));
    const snap = try slot.snapshot() orelse
        return testing.expect(bytes == null);
    defer slot.gpa.free(snap.bytes);
    const want = bytes orelse return error.TestUnexpectedSnapshot;
    try testing.expectEqualStrings(want, snap.bytes);
    var hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(want, &hash, .{});
    try testing.expectEqualSlices(u8, &hash, &snap.id.hash);
    try testing.expectEqual(version, snap.id.version);
}

test "RulesSlot: refresh publishes v1 with the file's SHA-256; snapshot copies the bytes" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes + 16]u8 = undefined;
    var slot = try tmpSlot(&tmp, &buf);
    defer slot.deinit();

    try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = "abc" });
    const p = slot.refresh() orelse return error.TestExpectedPublish;
    try testing.expect(p.old == null);
    try expectSnapshot(&slot, 1, "abc");

    var out: [64]u8 = undefined;
    const text = try std.fmt.bufPrint(&out, "{f} / {f}", .{ p.new, orNone(p.old) });
    try testing.expectEqualStrings("v1 sha256:ba7816bf8f01 / none", text);
}

test "RulesSlot: identical bytes publish nothing; new bytes name the old id" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes + 16]u8 = undefined;
    var slot = try tmpSlot(&tmp, &buf);
    defer slot.deinit();

    try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = "abc" });
    _ = slot.refresh() orelse return error.TestExpectedPublish;
    try testing.expect(slot.refresh() == null);
    try expectSnapshot(&slot, 1, "abc");

    try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = "abcd" });
    const p = slot.refresh() orelse return error.TestExpectedPublish;
    try testing.expectEqual(@as(u64, 1), p.old.?.version);
    try testing.expectEqual(@as(u64, 2), p.new.version);
    try expectSnapshot(&slot, 2, "abcd");
}

test "RulesSlot: a missing file or one over 1 MiB keeps the snapshot" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes + 16]u8 = undefined;
    var slot = try tmpSlot(&tmp, &buf);
    defer slot.deinit();

    try testing.expect(slot.refresh() == null);
    try expectSnapshot(&slot, 0, null);

    try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = "abc" });
    _ = slot.refresh() orelse return error.TestExpectedPublish;

    const big = try testing.allocator.alloc(u8, MAX_RULES_BYTES + 1);
    defer testing.allocator.free(big);
    @memset(big, '-');
    try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = big });
    try testing.expect(slot.refresh() == null);
    try expectSnapshot(&slot, 1, "abc");

    try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = big[0..MAX_RULES_BYTES] });
    _ = slot.refresh() orelse return error.TestExpectedPublish;
    try expectSnapshot(&slot, 2, big[0..MAX_RULES_BYTES]);

    try tmp.dir.deleteFile(testing.io, "rules.lua");
    try testing.expect(slot.refresh() == null);
    try testing.expectEqual(@as(u64, 2), slot.version.load(.acquire));
}

test "readHashed: returns the bytes and their SHA-256" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes + 16]u8 = undefined;
    const path = try test_util.tmpDbPath(&tmp, "rules.lua", &buf);

    try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = "abc" });
    const r = try readHashed(testing.io, testing.allocator, path);
    defer testing.allocator.free(r.bytes);
    try testing.expectEqualStrings("abc", r.bytes);
    try testing.expectEqualStrings("ba7816bf8f01", &std.fmt.bytesToHex(r.hash[0..HASH_SHOWN], .lower));
}

test "readHashed: MAX_RULES_BYTES reads, one byte more is StreamTooLong" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes + 16]u8 = undefined;
    const path = try test_util.tmpDbPath(&tmp, "rules.lua", &buf);

    const big = try testing.allocator.alloc(u8, MAX_RULES_BYTES + 1);
    defer testing.allocator.free(big);
    @memset(big, '-');
    try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = big[0..MAX_RULES_BYTES] });
    const r = try readHashed(testing.io, testing.allocator, path);
    testing.allocator.free(r.bytes);

    try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = big });
    try testing.expectError(error.StreamTooLong, readHashed(testing.io, testing.allocator, path));
}

test "readHashed: missing file is FileNotFound" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes + 16]u8 = undefined;
    const path = try test_util.tmpDbPath(&tmp, "rules.lua", &buf);
    try testing.expectError(error.FileNotFound, readHashed(testing.io, testing.allocator, path));
}
