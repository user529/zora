//! check.zig — zora-check: tell whether a worker will accept a rules file.
//!
//! `zora-check <rules.lua>` runs the file through the worker's own engine
//! and loader (LuaEngine.init(), LuaEngine.loadBuffer()) and prints one JSON
//! line on stdout:
//!
//!   {"ok":true,"rules":"sha256:4f1c2a9e7b0d","handlers":{"on_message":true,"on_schedule":false},"rules_api":1,"lua":"5.5.1"}
//!   {"ok":false,"rules":"sha256:9a03e1d2c4b8","error":"rules.lua:2: ...","lua":"5.5.1"}
//!   {"ok":false,"rules":null,"error":"rules.lua: FileNotFound","lua":"5.5.1"}
//!
//! `rules` is the hash the server's banner and reload lines print for the
//! same bytes (rules_snapshot.readHashed()). Exit status: 0 ok, 1 not ok,
//! 2 usage.
//!
//! There is no database and no Telegram. Every function in `bot` is
//! replaced by a stub that raises (stubBot()), so `tg.*` raises too;
//! `bot.rules_api_version` and `json.*` stay real. `print` writes to
//! stderr, so stdout carries the report alone.

const std = @import("std");
const ziglua = @import("ziglua");
const lua_engine = @import("lua_engine.zig");
const lua_api = @import("lua_api.zig");
const rules_snapshot = @import("rules_snapshot.zig");
const config = @import("config.zig");

const Lua = ziglua.Lua;
const log = std.log.scoped(.check);

/// The `ApiCtx` of a check. `db` is never set: only `bot.*` functions read
/// it, and stubBot() replaces all of them before the rules run.
/// `json_max_bytes` is the server's default; no upload is reachable, so
/// `max_file_bytes` is 0.
fn checkCtx(gpa: std.mem.Allocator, io: std.Io) lua_api.ApiCtx {
    return .{ .db = undefined, .allocator = gpa, .io = io, .max_file_bytes = 0, .json_max_bytes = config.JSON_MAX_BYTES_DEFAULT };
}

/// Replace every function in the global `bot` table with a stub that raises
/// `bot.<name>: not available in zora-check (called at load time)`. Other
/// values stay. The walk covers whatever lua_api.register() installed, so
/// a new `bot.*` function is stubbed without a change here.
fn stubBot(lua: *Lua) void {
    _ = lua.getGlobal("bot");
    defer lua.pop(1);
    const bot = lua.getTop();
    lua.pushNil();
    while (lua.next(bot)) : (lua.pop(1)) {
        if (lua.typeOf(-1) != .function) continue;
        // Stack: key, value. Replacing the value of an existing key keeps
        // next() valid.
        lua.pushValue(-2);
        lua.pushValue(-1);
        lua.pushClosure(stub, 1);
        lua.setTable(bot);
    }
}

/// The stub behind every `bot.*` function; its upvalue is the name.
fn stub(state: ?*ziglua.LuaState) callconv(.c) c_int {
    const lua: *Lua = @ptrCast(state.?);
    const name = lua.toString(Lua.upvalueIndex(1)) catch unreachable; // a string key
    lua.raiseErrorStr("bot.%s: not available in zora-check (called at load time)", .{name.ptr});
}

/// `print` as the base library writes it (each argument through
/// `tostring`, tab-separated, newline), to stderr. Every argument is
/// converted before stderr is locked, because a `__tostring` that raises
/// would leave the lock held. Each one is converted in place: a C function
/// is sure of only `LUA_MINSTACK` free slots, and `print` takes any number
/// of arguments.
fn stderrPrint(state: ?*ziglua.LuaState) callconv(.c) c_int {
    const lua: *Lua = @ptrCast(state.?);
    const n = lua.getTop();
    var i: i32 = 1;
    while (i <= n) : (i += 1) {
        _ = lua.toStringEx(i);
        lua.replace(i);
    }
    var buf: [256]u8 = undefined;
    const locked = std.debug.lockStderr(&buf);
    defer std.debug.unlockStderr();
    const w = &locked.file_writer.interface;
    i = 1;
    while (i <= n) : (i += 1) {
        if (i > 1) w.writeByte('\t') catch {};
        w.writeAll(lua.toString(i) catch unreachable) catch {};
    }
    w.writeByte('\n') catch {};
    w.flush() catch {};
    return 0;
}

/// What a check found.
const Outcome = union(enum) {
    /// The check did not run on the file: readHashed() could not read it
    /// whole, or the engine could not start. `hash` is null when the read
    /// failed; `why` says what failed.
    refused: struct { hash: ?[32]u8, why: []const u8 },
    /// The load failed: the file's hash and the error text.
    failed: struct { hash: [32]u8, text: []const u8 },
    /// The load succeeded: the file's hash and which handlers it defines,
    /// in `lua_engine.HANDLERS` order.
    passed: struct { hash: [32]u8, handlers: [lua_engine.HANDLERS.len]bool },
};

/// Read the file at `path` and load it the way a worker does. A failed
/// load leaves its error text in `diag`.
fn evaluate(gpa: std.mem.Allocator, io: std.Io, path: []const u8, diag: *lua_engine.LoadDiag) Outcome {
    const read = rules_snapshot.readHashed(io, gpa, path) catch |err| return .{ .refused = .{
        .hash = null,
        .why = if (err == error.StreamTooLong) "over 1 MiB" else @errorName(err),
    } };
    defer gpa.free(read.bytes);

    var ctx = checkCtx(gpa, io);
    var engine = lua_engine.LuaEngine.init(gpa, &ctx) catch |err|
        return .{ .refused = .{ .hash = read.hash, .why = @errorName(err) } };
    defer engine.deinit();
    const lua = engine.lua;
    stubBot(lua);
    lua.pushFunction(stderrPrint);
    lua.setGlobal("print");

    engine.loadBuffer(read.bytes, path, diag) catch
        return .{ .failed = .{ .hash = read.hash, .text = diag.text() } };

    // Read raw, as the loader's handler check does: rules may put an
    // `__index` on `_G`.
    lua.pushGlobalTable();
    defer lua.pop(1);
    var handlers: [lua_engine.HANDLERS.len]bool = undefined;
    for (lua_engine.HANDLERS, &handlers) |h, *defined| {
        _ = lua.pushString(h);
        defined.* = lua.getTableRaw(-2) == .function;
        lua.pop(1);
    }
    return .{ .passed = .{ .hash = read.hash, .handlers = handlers } };
}

/// Check the rules file at `path` and write the report to `out` as one
/// JSON line. Returns the report's `ok`.
fn check(gpa: std.mem.Allocator, io: std.Io, path: []const u8, out: *std.Io.Writer) std.Io.Writer.Error!bool {
    var diag: lua_engine.LoadDiag = .{};
    const outcome = evaluate(gpa, io, path, &diag);
    const ok = outcome == .passed;

    var s: std.json.Stringify = .{ .writer = out };
    try s.beginObject();
    try s.objectField("ok");
    try s.write(ok);
    switch (outcome) {
        .refused => |r| {
            try writeRules(&s, r.hash);
            try writeError(&s, &.{ path, ": ", r.why });
        },
        .failed => |f| {
            try writeRules(&s, f.hash);
            try writeError(&s, &.{f.text});
        },
        .passed => |p| {
            try writeRules(&s, p.hash);
            try s.objectField("handlers");
            try s.beginObject();
            for (lua_engine.HANDLERS, p.handlers) |h, defined| {
                try s.objectField(h);
                try s.write(defined);
            }
            try s.endObject();
            try s.objectField("rules_api");
            try s.write(lua_engine.RULES_API_VERSION);
        },
    }
    try s.objectField("lua");
    try s.write(lua_engine.LUA_RELEASE);
    try s.endObject();
    try out.writeByte('\n');
    return ok;
}

/// Write the `rules` field: the hash as the banner prints it
/// (`"sha256:4f1c2a9e7b0d"`), or null when readHashed() could not read the
/// file.
fn writeRules(s: *std.json.Stringify, hash: ?[32]u8) std.Io.Writer.Error!void {
    try s.objectField("rules");
    const h = hash orelse return s.write(null);
    try s.print("\"{f}\"", .{rules_snapshot.orHash(.{ .version = 0, .hash = h })});
}

/// Write the `error` field: `parts` joined into one JSON string. A byte
/// that does not start a valid UTF-8 sequence becomes U+FFFD: std.json
/// would write a non-UTF-8 string as an array of numbers, and error text
/// quotes source bytes and paths, which may be anything.
fn writeError(s: *std.json.Stringify, parts: []const []const u8) std.Io.Writer.Error!void {
    try s.objectField("error");
    try s.beginWriteRaw();
    const out = s.writer;
    try out.writeByte('"');
    for (parts) |text| {
        var start: usize = 0;
        var i: usize = 0;
        while (i < text.len) {
            const len = std.unicode.utf8ByteSequenceLength(text[i]) catch 0;
            if (len != 0 and i + len <= text.len and std.unicode.utf8ValidateSlice(text[i..][0..len])) {
                i += len;
                continue;
            }
            try std.json.Stringify.encodeJsonStringChars(text[start..i], .{}, out);
            try out.writeAll("\u{FFFD}");
            i += 1;
            start = i;
        }
        try std.json.Stringify.encodeJsonStringChars(text[start..], .{}, out);
    }
    try out.writeByte('"');
    s.endWriteRaw();
}

/// Entry point: exactly one argument, the rules file. Writes the report to
/// stdout and returns 0 when it says ok, 1 when not, 2 on a usage error
/// (no argument, more than one, or a flag).
/// No unit test calls it, so its `err` logs cannot fail the test build.
pub fn main(init: std.process.Init) u8 {
    const gpa = std.heap.c_allocator;
    const io = init.io;
    const argv = init.minimal.args.toSlice(init.arena.allocator()) catch {
        log.err("cannot read command-line arguments", .{});
        return 2;
    };
    // An argument that starts with `-` is a flag, and zora-check takes none;
    // a bare `-` would mean stdin, which zora-check does not read. An
    // operator passes a file named so as `./-name`.
    if (argv.len != 2 or std.mem.startsWith(u8, argv[1], "-")) {
        log.err("usage: zora-check <rules.lua>", .{});
        return 2;
    }

    var buf: [4096]u8 = undefined;
    var stdout = std.Io.File.stdout().writer(io, &buf);
    const ok = check(gpa, io, argv[1], &stdout.interface) catch {
        log.err("cannot write the report to stdout", .{});
        return 1;
    };
    stdout.interface.flush() catch {
        log.err("cannot write the report to stdout", .{});
        return 1;
    };
    return if (ok) 0 else 1;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;
const test_util = @import("test_util.zig");

/// The report check() writes for a rules file holding `src`, parsed. The
/// caller deinits the result.
fn checkSource(src: []const u8) !std.json.Parsed(std.json.Value) {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes + 16]u8 = undefined;
    const path = try test_util.tmpDbPath(&tmp, "rules.lua", &buf);
    try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = src });
    return checkPath(path);
}

/// The report check() writes for the file at `path`, parsed; check() must
/// return the report's `ok` and end the line with one newline.
fn checkPath(path: []const u8) !std.json.Parsed(std.json.Value) {
    var out: std.Io.Writer.Allocating = .init(testing.allocator);
    defer out.deinit();
    const ok = try check(testing.allocator, testing.io, path, &out.writer);
    const line = out.written();
    try testing.expect(std.mem.endsWith(u8, line, "}\n"));
    try testing.expectEqual(@as(?usize, line.len - 1), std.mem.findScalar(u8, line, '\n'));
    const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, line, .{});
    errdefer parsed.deinit();
    try testing.expectEqual(ok, parsed.value.object.get("ok").?.bool);
    return parsed;
}

fn field(report: std.json.Parsed(std.json.Value), name: []const u8) std.json.Value {
    return report.value.object.get(name) orelse .null;
}

/// Expect `lua` to be the report's last field and to hold `LUA_RELEASE`.
/// The last position shows that check() writes the field once, after the
/// outcome's own fields, so every outcome carries it.
fn expectLuaLast(report: std.json.Parsed(std.json.Value)) !void {
    const keys = report.value.object.keys();
    try testing.expectEqualStrings("lua", keys[keys.len - 1]);
    try testing.expectEqualStrings(lua_engine.LUA_RELEASE, field(report, "lua").string);
}

/// Expect a failed report whose error text contains `needle`; return it
/// parsed. The caller deinits the result.
fn expectFailure(src: []const u8, needle: []const u8) !std.json.Parsed(std.json.Value) {
    const r = try checkSource(src);
    errdefer r.deinit();
    try testing.expect(!field(r, "ok").bool);
    const text = field(r, "error").string;
    if (std.mem.find(u8, text, needle) == null) {
        std.debug.print("error text {s} lacks {s}\n", .{ text, needle });
        return error.TestUnexpectedError;
    }
    return r;
}

const ON_MESSAGE = "function on_message(u) return {} end\n";

test "check: valid rules → ok, handlers, rules_api, lua, banner hash" {
    {
        const r = try checkSource(ON_MESSAGE);
        defer r.deinit();
        try testing.expect(field(r, "ok").bool);
        const handlers = field(r, "handlers").object;
        try testing.expect(handlers.get("on_message").?.bool);
        try testing.expect(!handlers.get("on_schedule").?.bool);
        try testing.expectEqual(@as(i64, 1), field(r, "rules_api").integer);
        try expectLuaLast(r);
        var hash: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(ON_MESSAGE, &hash, .{});
        var want: [19]u8 = undefined;
        _ = try std.fmt.bufPrint(&want, "sha256:{s}", .{std.fmt.bytesToHex(hash[0..6], .lower)});
        try testing.expectEqualStrings(&want, field(r, "rules").string);
    }
    const r = try checkSource(ON_MESSAGE ++ "function on_schedule(p, id) return {} end\n");
    defer r.deinit();
    try testing.expect(field(r, "handlers").object.get("on_schedule").?.bool);
}

test "check: a failed load names file:line and keeps the hash" {
    const r = try expectFailure("local cfg\nlocal x = cfg.limit\n" ++ ON_MESSAGE, "rules.lua:2:");
    defer r.deinit();
    try testing.expect(std.mem.startsWith(u8, field(r, "rules").string, "sha256:"));
    try expectLuaLast(r);
}

test "check: bot.* at load time raises the stub message" {
    (try expectFailure("bot.get_global('x')\n" ++ ON_MESSAGE, "bot.get_global: not available in zora-check (called at load time)")).deinit();
    (try expectFailure("tg.sendMessage{}\n" ++ ON_MESSAGE, "bot.emit: not available in zora-check")).deinit();
}

test "check: json and rules_api_version stay real" {
    const r = try checkSource(
        \\local c = json.decode('{"a":1}') assert(c.a == 1)
        \\assert(bot.rules_api_version == 1)
        \\
    ++ ON_MESSAGE);
    defer r.deinit();
    try testing.expect(field(r, "ok").bool);
}

test "check: pcall around a stub and rebinding bot or print still pass" {
    const r = try checkSource(
        \\assert(not pcall(bot.get_global, "x"))
        \\local print = print
        \\bot = bot or {}
        \\
    ++ ON_MESSAGE);
    defer r.deinit();
    try testing.expect(field(r, "ok").bool);
}

test "check: print takes any number of arguments" {
    const r = try checkSource(
        \\local t = {} for i = 1, 200 do t[i] = i end
        \\print(table.unpack(t))
        \\
    ++ ON_MESSAGE);
    defer r.deinit();
    try testing.expect(field(r, "ok").bool);
}

test "check: error text is valid JSON for invalid UTF-8 and quotes" {
    const r = try checkSource("error(\"\\xff \\\"q\\\" \\\\\")\n");
    defer r.deinit();
    const text = field(r, "error").string;
    try testing.expect(std.unicode.utf8ValidateSlice(text));
    try testing.expect(std.mem.find(u8, text, "\u{FFFD} \"q\" \\") != null);
}

test "check: missing file → rules null" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes + 16]u8 = undefined;
    const path = try test_util.tmpDbPath(&tmp, "missing.lua", &buf);
    const r = try checkPath(path);
    defer r.deinit();
    try testing.expect(!field(r, "ok").bool);
    try testing.expect(field(r, "rules") == .null);
    try expectLuaLast(r);
    var want: [std.fs.max_path_bytes + 32]u8 = undefined;
    try testing.expectEqualStrings(try std.fmt.bufPrint(&want, "{s}: FileNotFound", .{path}), field(r, "error").string);
}

test "check: an engine that cannot start names the file and keeps the hash" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes + 16]u8 = undefined;
    const path = try test_util.tmpDbPath(&tmp, "rules.lua", &buf);
    try tmp.dir.writeFile(testing.io, .{ .sub_path = "rules.lua", .data = ON_MESSAGE });

    // Count the allocations of the read, then fail the next one: the first
    // allocation of LuaEngine.init().
    var counting: std.testing.FailingAllocator = .init(testing.allocator, .{});
    const read = try rules_snapshot.readHashed(testing.io, counting.allocator(), path);
    testing.allocator.free(read.bytes);
    var failing: std.testing.FailingAllocator = .init(testing.allocator, .{ .fail_index = counting.alloc_index });

    var out: std.Io.Writer.Allocating = .init(testing.allocator);
    defer out.deinit();
    try testing.expect(!try check(failing.allocator(), testing.io, path, &out.writer));
    const r = try std.json.parseFromSlice(std.json.Value, testing.allocator, out.written(), .{});
    defer r.deinit();
    try testing.expect(std.mem.startsWith(u8, field(r, "rules").string, "sha256:"));
    var want: [std.fs.max_path_bytes + 32]u8 = undefined;
    try testing.expectEqualStrings(try std.fmt.bufPrint(&want, "{s}: OutOfMemory", .{path}), field(r, "error").string);
}

test "stubBot: every bot function is a stub" {
    var ctx = checkCtx(testing.allocator, testing.io);
    var engine = try lua_engine.LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();
    stubBot(engine.lua);

    const lua = engine.lua;
    _ = lua.getGlobal("bot");
    const bot = lua.getTop();
    var stubs: usize = 0;
    lua.pushNil();
    while (lua.next(bot)) : (lua.pop(1)) {
        if (lua.typeOf(-1) != .function) continue;
        const name = try lua.toString(-2);
        lua.pushValue(-1);
        try testing.expectError(error.LuaRuntime, lua.protectedCall(.{}));
        var want: [64]u8 = undefined;
        const prefix = try std.fmt.bufPrint(&want, "bot.{s}: not available in zora-check", .{name});
        try testing.expect(std.mem.startsWith(u8, try lua.toString(-1), prefix));
        lua.pop(1);
        stubs += 1;
    }
    try testing.expect(stubs >= 18);
}
