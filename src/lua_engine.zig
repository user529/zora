//! lua_engine.zig — load rules.lua and run its handlers as coroutines.
//!
//! One LuaEngine per worker thread; never shared between threads.
//!
//! Lifecycle:
//!   init(allocator, ctx)  → allocates Lua state, opens safe stdlib, registers bot.*
//!   loadBuffer(bytes, path, diag)
//!                         → run the rules file's bytes in a staging `_ENV`,
//!                           check its handlers, merge into `_G`; error text
//!                           into diag
//!   startHandler(...)     → runs on_message/on_schedule as a new coroutine
//!   resumeHandler(...)    → resumes a coroutine parked on I/O or a tracked send
//!   deinit()              → closes Lua state
//!
//! A handler emits outgoing calls with `bot.emit{...}` or `tg.<method>{...}`,
//! and may also return a list of `{ method = "...", params = {...} }` tables.
//! When the coroutine finishes, the engine collects the emitted calls first,
//! then the returned ones, as []ApiCall (free with types.freeApiCalls).
//! loadString() and callOnMessage() are test-only wrappers.

const std = @import("std");
const ziglua = @import("ziglua");
const types = @import("types.zig");
const serializer = @import("serializer.zig");
const lua_api = @import("lua_api.zig");
const tg_schema = @import("tg_schema.zig");
const io_pool = @import("io_pool.zig");

const Lua = ziglua.Lua;
const log = std.log.scoped(.lua_engine);

// ---------------------------------------------------------------------------
// Version constants: `RULES_API_VERSION` goes up on a breaking bot.* API
// change; `LUA_RELEASE` follows the Lua the build links.
// ---------------------------------------------------------------------------

pub const RULES_API_VERSION: u32 = 1;

/// The Lua release built into the binary, such as `5.5.1`. The startup
/// banner and the `zora-check` report print it. translate-c cannot
/// translate the header's own `LUA_RELEASE` macro, so the constant joins
/// the three version numbers of `lua.h` instead.
pub const LUA_RELEASE: []const u8 = std.fmt.comptimePrint("{d}.{d}.{d}", .{
    ziglua.c.LUA_VERSION_MAJOR_N,
    ziglua.c.LUA_VERSION_MINOR_N,
    ziglua.c.LUA_VERSION_RELEASE_N,
});

/// Names of the global functions the engine calls. A rules file must define
/// `on_message`; a function whose name is a near miss of one of these is
/// taken for a misspelling (misspelledHandler()).
pub const HANDLERS = [_][]const u8{ "on_message", "on_schedule" };

// ---------------------------------------------------------------------------
// Coroutine handle and outcome
// ---------------------------------------------------------------------------

/// A live coroutine handler. Owned by the worker's inflight map while parked.
/// Unref'd (and GC-eligible) when the coroutine finishes or is reaped.
pub const CoroHandle = struct {
    thread:    *Lua,
    /// Registry reference keeping the thread alive (prevents GC).
    lua_ref:   i32,
    coro_id:   u32,
    worker_id: u8,
};

/// Result of startHandler or resumeHandler.
pub const CoroOutcome = union(enum) {
    /// Coroutine finished. Caller owns the slice; free with types.freeApiCalls.
    done:    []types.ApiCall,
    /// Coroutine yielded. Caller submits pending_job.io to the io_pool
    /// and stores the CoroHandle in the inflight entry.
    yielded: struct {
        handle:      CoroHandle,
        pending_job: lua_api.PendingJob,
    },
    /// Lua error or malformed body. Logged; no actions.
    err,
};

/// Release a live coroutine handle: clear the per-thread emit accumulator
/// from the Lua registry, then drop the integer registry ref.
///
/// Must be called on every code path that ends a coroutine's lifetime
/// EXCEPT processResume's .ok branch (which calls pushEmitBatch explicitly
/// before collecting actions).  Forgetting this causes a registry[thread]
/// entry to keep the Lua thread object alive indefinitely.
pub fn teardownCoro(main: *Lua, handle: CoroHandle) void {
    // Retrieve the thread object via its integer ref and use it as a key to
    // clear registry[thread_obj] from the main state — safe even for dead
    // (errored) coroutines whose internal call-info stack is unwound.
    _ = main.getIndexRaw(ziglua.registry_index, @as(ziglua.Integer, handle.lua_ref));
    main.pushNil();
    main.setTableRaw(ziglua.registry_index); // registry[thread_obj] = nil
    main.unref(ziglua.registry_index, handle.lua_ref);
}

/// Log a failed resume: the Lua error message lua_resume left on top of
/// `thread`, followed by the coroutine's stack traceback. The traceback is
/// built on `main`, because `thread` is dead after the error (the same pairing
/// `debug.traceback(co, msg)` uses). Logs at warn: a rule error is survivable,
/// and the worker carries on with the next update.
fn logResumeError(main: *Lua, thread: *Lua, handler: []const u8, err: anyerror) void {
    const msg: ?[:0]const u8 = thread.toString(-1) catch null;
    main.traceback(thread, msg, 0);
    defer main.pop(1);
    const trace = main.toString(-1) catch @errorName(err);
    log.warn("{s} failed: {s}", .{ handler, trace });
}

/// Message handler for a rules chunk run under `pcall`: turn the error object
/// into text and append the stack traceback, as msghandler() in the standalone
/// `lua` interpreter does. It is a C function because the engine does not open
/// the debug library.
fn loadMsgHandler(state: ?*ziglua.LuaState) callconv(.c) c_int {
    const lua: *Lua = @ptrCast(state.?);
    const msg: [:0]const u8 = lua.toString(1) catch blk: {
        if (lua.callMeta(1, "__tostring")) {
            if (lua.typeOf(-1) == .string) return 1;
        } else |_| {}
        break :blk lua.pushFString("(error object is a %s value)", .{lua.typeNameIndex(1).ptr});
    };
    lua.traceback(lua, msg, 1);
    return 1;
}

/// Room for the error text of one failed rules load.
const LOAD_DIAG_BYTES: usize = 1024;
const TRUNCATED_MARK = " [truncated]";

/// Error text of a failed rules load, owned by the caller. Text longer than
/// the buffer is cut at a UTF-8 character boundary and ends with
/// " [truncated]".
pub const LoadDiag = struct {
    buf: [LOAD_DIAG_BYTES]u8 = undefined,
    len: usize = 0,

    pub fn text(self: *const LoadDiag) []const u8 {
        return self.buf[0..self.len];
    }

    fn set(self: *LoadDiag, msg: []const u8) void {
        if (msg.len <= self.buf.len) {
            @memcpy(self.buf[0..msg.len], msg);
            self.len = msg.len;
            return;
        }
        // The cut backs up to the start of a UTF-8 sequence, so the kept text
        // does not end in half a character.
        var keep = self.buf.len - TRUNCATED_MARK.len;
        while (keep > 0 and msg[keep] & 0xC0 == 0x80) keep -= 1;
        @memcpy(self.buf[0..keep], msg[0..keep]);
        @memcpy(self.buf[keep..][0..TRUNCATED_MARK.len], TRUNCATED_MARK);
        self.len = keep + TRUNCATED_MARK.len;
    }
};

/// Most edits a name may be away from a handler's and still count as a
/// misspelling of it.
const MISSPELL_EDITS: usize = 2;
/// Longest name misspelledHandler() compares; a longer one is no near miss.
const NAME_MAX: usize = blk: {
    var longest: usize = 0;
    for (HANDLERS) |h| longest = @max(longest, h.len);
    break :blk longest + MISSPELL_EDITS;
};

/// Return the handler that `name` looks like a misspelling of, or null.
/// The name is lower-cased (ASCII) first, so `On_Message` counts; a name
/// equal to a handler is no misspelling.
fn misspelledHandler(name: []const u8) ?[]const u8 {
    if (name.len > NAME_MAX) return null;
    for (HANDLERS) |h| if (std.mem.eql(u8, name, h)) return null;
    var buf: [NAME_MAX]u8 = undefined;
    const lower = std.ascii.lowerString(&buf, name);
    for (HANDLERS) |h| if (editDistance(lower, h) <= MISSPELL_EDITS) return h;
    return null;
}

/// Optimal string alignment distance: the fewest inserts, deletes,
/// substitutions and swaps of adjacent bytes that turn `a` into `b`. Both
/// are at most `NAME_MAX` bytes.
fn editDistance(a: []const u8, b: []const u8) usize {
    std.debug.assert(a.len <= NAME_MAX and b.len <= NAME_MAX);
    // `rows[i % 3]` holds row `i`: the distances from `a[0..i]` to each
    // prefix of `b`. A swap looks back two rows, so three are kept.
    var rows: [3][NAME_MAX + 1]usize = undefined;
    for (0..b.len + 1) |j| rows[0][j] = j;
    for (1..a.len + 1) |i| {
        const prev = &rows[(i - 1) % 3];
        const cur = &rows[i % 3];
        cur[0] = i;
        for (1..b.len + 1) |j| {
            const cost: usize = @intFromBool(a[i - 1] != b[j - 1]);
            var d = @min(prev[j] + 1, cur[j - 1] + 1, prev[j - 1] + cost);
            if (i > 1 and j > 1 and a[i - 1] == b[j - 2] and a[i - 2] == b[j - 1])
                d = @min(d, rows[(i - 2) % 3][j - 2] + 1);
            cur[j] = d;
        }
    }
    return rows[a.len % 3][b.len];
}

/// Instruction hook — fires after 10M instructions per resume.
fn hookCountLimit(lua: *Lua, _: ziglua.Event, _: *ziglua.DebugInfo) void {
    lua.raiseErrorStr("instruction limit exceeded", .{});
}

const INSTRUCTION_CAP: i32 = 10_000_000;

/// Alignment of every block luaAlloc() hands to Lua: what malloc() promises.
const lua_alignment = @alignOf(std.c.max_align_t);

/// Serve Lua's allocation requests from the `std.mem.Allocator` that `ud`
/// points to, by Lua's `lua_Alloc` contract: `nsize == 0` frees `ptr`, a
/// null `ptr` asks for a new block of `nsize` bytes, and anything else
/// resizes the block of `osize` bytes at `ptr`. init() creates the state
/// through this function because ziglua's `Lua.init` passes Lua 5.5's
/// `lua_newstate` a hash seed of 0; once ziglua can create a state with a
/// caller's seed, this function goes. `ud` must be a `*std.mem.Allocator`
/// allocated from the allocator it points to, because ziglua's
/// `Lua.deinit` reads it back with `lua_getallocf` and destroys it there.
fn luaAlloc(ud: ?*anyopaque, ptr: ?*anyopaque, osize: usize, nsize: usize) callconv(.c) ?*align(lua_alignment) anyopaque {
    // Never null: the one state created with this function gets a non-null
    // `ud`, and no code calls `lua_setallocf`.
    const a: *std.mem.Allocator = @ptrCast(@alignCast(ud.?));
    const old: ?[*]align(lua_alignment) u8 = @ptrCast(@alignCast(ptr));
    if (nsize == 0) {
        if (old) |p| a.free(p[0..osize]);
        return null;
    }
    // A null return is how a `lua_Alloc` reports no memory: Lua collects
    // garbage, retries, and then raises its memory error.
    if (old) |p| {
        const block = a.realloc(p[0..osize], nsize) catch return null;
        return block.ptr;
    }
    const block = a.alignedAlloc(u8, .fromByteUnits(lua_alignment), nsize) catch return null;
    return block.ptr;
}

// ---------------------------------------------------------------------------
// LuaEngine
// ---------------------------------------------------------------------------

pub const LuaEngine = struct {
    lua: *Lua,
    allocator: std.mem.Allocator,
    /// Hot-reloadable schema for outgoing-call validation. null → no schema.
    schema_slot: ?*tg_schema.SchemaSlot = null,
    /// Validation policy. `.off` (the default) disables validation.
    validation: types.ValidationMode = .off,

    /// Create a new Lua state with safe stdlib and the bot.* API registered.
    /// `ctx` must outlive this engine.
    pub fn init(allocator: std.mem.Allocator, ctx: *lua_api.ApiCtx) !LuaEngine {
        // The seed randomizes Lua's string hashes, so that no one can
        // compute colliding keys ahead of time. `ud` lives on the heap
        // because the state keeps it until Lua.deinit() destroys it; a
        // `*Lua` is the `lua_State` pointer under ziglua's type.
        const ud = try allocator.create(std.mem.Allocator);
        ud.* = allocator;
        var seed: c_uint = undefined;
        ctx.io.random(std.mem.asBytes(&seed));
        const state = ziglua.c.lua_newstate(luaAlloc, ud, seed) orelse {
            allocator.destroy(ud);
            return error.OutOfMemory;
        };
        const lua: *Lua = @ptrCast(state);
        errdefer lua.deinit();

        // Open only the safe subset of the standard library.
        lua.openBase();
        lua.openMath();
        lua.openString();
        lua.openTable();
        lua.openUtf8();
        // io, os, package, debug are intentionally NOT opened.

        // dofile and loadfile are registered by openBase but read from the
        // filesystem — remove them so rules cannot escape the sandbox.
        lua.pushNil();
        lua.setGlobal("dofile");
        lua.pushNil();
        lua.setGlobal("loadfile");

        // Register bot.* API and bot.rules_api_version.
        lua_api.register(lua, ctx, RULES_API_VERSION);

        return LuaEngine{ .lua = lua, .allocator = allocator };
    }

    pub fn deinit(self: *LuaEngine) void {
        self.lua.deinit();
    }

    /// Enable schema validation for subsequent callOnMessage invocations.
    /// `slot` may be null; mode `.off` disables validation regardless.
    pub fn setValidation(
        self: *LuaEngine,
        slot: ?*tg_schema.SchemaSlot,
        mode: types.ValidationMode,
    ) void {
        self.schema_slot = slot;
        self.validation = mode;
    }

    /// Load and run the rules file's `bytes`; `path` names the file in the
    /// chunk name (`"@<path>"`) and in check errors. The file must define
    /// `on_message` and no function whose name is a misspelled handler
    /// (checkHandlers()). The file's global assignments reach `_G` only when
    /// the whole load succeeds (runChunk()). On any failure, returns
    /// `error.LuaError` and leaves the error text in `diag`; the caller logs
    /// it. An error raised while the chunk runs carries a stack traceback.
    /// The chunk's return values are dropped, so the main stack top is the
    /// same after the call as before it.
    pub fn loadBuffer(self: *LuaEngine, bytes: []const u8, path: []const u8, diag: *LoadDiag) error{LuaError}!void {
        const lua = self.lua;
        const top = lua.getTop();
        defer lua.setTop(top);
        var name_buf: [std.fs.max_path_bytes + 2]u8 = undefined;
        const name = std.mem.printSentinel(&name_buf, "@{s}", .{path}, 0) catch
            return checkFailed(diag, "rules path too long: {s}", .{path});
        // The value of `on_message` in `_G` before the run tells whether the
        // file replaced it through `_G`. The read is raw, because rules may
        // put an `__index` on `_G`.
        lua.pushGlobalTable();
        _ = lua.pushString("on_message");
        _ = lua.getTableRaw(-2);
        const old_on_message = lua.getTop();
        // The engine calls luaL_loadbufferx() itself: ziglua's loadBuffer()
        // treats every status but ok, syntax and memory as unreachable, and
        // the parser returns `LUA_ERRRUN` for a chunk nested past its C-stack
        // limit.
        const src = skipPrefix(bytes);
        try self.runChunk(ziglua.c.luaL_loadbufferx(@ptrCast(lua), src.ptr, src.len, name.ptr, "bt"), diag);
        try self.checkHandlers(path, old_on_message, diag);
        self.mergeStaging();
    }

    /// Drop what luaL_loadfilex() skips before it parses a file: a UTF-8
    /// BOM, then a first line starting with `#` (a shebang). The newline
    /// that ends that line stays, so line numbers in errors do not shift.
    fn skipPrefix(bytes: []const u8) []const u8 {
        var src = bytes;
        if (std.mem.startsWith(u8, src, "\xEF\xBB\xBF")) src = src[3..];
        if (src.len > 0 and src[0] == '#')
            src = src[std.mem.findScalar(u8, src, '\n') orelse src.len ..];
        return src;
    }

    /// Check the handlers a rules file defined; the staging table runChunk()
    /// left is on top. The first failure fills `diag` and fails the load:
    /// a function named like a misspelled handler, a handler name holding
    /// something other than a function, or no `on_message` at all. The file
    /// may define `on_message` by name (in the staging table) or through
    /// `_G`; `old_on_message` is the stack index of the value `_G` held
    /// before the run. The staging table is on top again on return.
    fn checkHandlers(self: *LuaEngine, path: []const u8, old_on_message: i32, diag: *LoadDiag) error{LuaError}!void {
        const lua = self.lua;
        const staging = lua.getTop();
        defer lua.setTop(staging);
        lua.pushGlobalTable();
        const globals = lua.getTop();

        lua.pushNil();
        while (lua.next(staging)) : (lua.pop(1)) {
            // Reading a number key as a string would convert it in place and
            // break next(), so only string keys are read.
            if (lua.typeOf(-2) != .string or lua.typeOf(-1) != .function) continue;
            const name = lua.toString(-2) catch unreachable;
            if (misspelledHandler(name)) |h|
                return checkFailed(diag, "{s}: {s} looks like a misspelled {s}", .{ path, name, h });
        }

        for (HANDLERS) |h| {
            _ = lua.pushString(h);
            const t = lua.getTableRaw(staging);
            if (t != .nil and t != .function)
                return checkFailed(diag, "{s}: {s} is a {s}, not a function", .{ path, h, lua.typeName(t) });
            lua.pop(1);
        }

        _ = lua.pushString("on_message");
        if (lua.getTableRaw(staging) == .function) return;
        _ = lua.pushString("on_message");
        if (lua.getTableRaw(globals) == .function and !lua.equalRaw(-1, old_on_message)) return;
        return checkFailed(diag, "{s}: rules define no on_message function", .{path});
    }

    /// Load and run a Lua string through the same staging and merge as
    /// loadBuffer(), without its handler checks, dropping the error text.
    /// Test-facing only: production loads the rules file's bytes from the
    /// published snapshot (loadBuffer()). It stays, and stays `pub`, because
    /// the test suites in lua_engine.zig and lua_api.zig load snippets with
    /// no `on_message`; no production code calls it.
    pub fn loadString(self: *LuaEngine, src: [:0]const u8) error{LuaError}!void {
        var diag: LoadDiag = .{};
        const top = self.lua.getTop();
        defer self.lua.setTop(top);
        try self.runChunk(ziglua.c.luaL_loadstring(@ptrCast(self.lua), src.ptr), &diag);
        self.mergeStaging();
    }

    /// Finish a load. When `load_status` is not `LUA_OK`, the error message is
    /// on top of the stack and the load fails. Otherwise the chunk is on top:
    /// it runs under `pcall` with loadMsgHandler(), with a staging table as
    /// its `_ENV`, and its results are dropped. The staging table reads
    /// through to `_G`, so global assignments land in it and `_G` is not
    /// touched. Whatever the outcome, `_ENV` is then `_G` again, for the
    /// chunk and every closure it created, since they share that upvalue. On
    /// success the staging table is left on top for mergeStaging(). The
    /// caller restores the stack top.
    fn runChunk(self: *LuaEngine, load_status: c_int, diag: *LoadDiag) error{LuaError}!void {
        if (load_status != ziglua.c.LUA_OK) return self.loadFailed(diag);
        const lua = self.lua;
        const chunk = lua.getTop();
        lua.pushGlobalTable(); // taken from the registry: rules may reassign `_G`
        const globals = lua.getTop();
        lua.newTable();
        const staging = lua.getTop();
        lua.newTable();
        lua.pushValue(globals);
        lua.setField(-2, "__index");
        lua.setMetatable(staging);

        // A binary chunk may have no upvalue: it cannot reach globals, and
        // runs unstaged.
        lua.pushValue(staging);
        if (lua.setUpvalue(chunk, 1)) |_| {} else |_| lua.pop(1);
        lua.pushFunction(loadMsgHandler);
        const handler = lua.getTop();
        lua.pushValue(chunk);
        const ran = lua.protectedCall(.{ .results = 0, .msg_handler = handler });
        lua.pushValue(globals);
        if (lua.setUpvalue(chunk, 1)) |_| {} else |_| lua.pop(1);
        ran catch return self.loadFailed(diag); // the error is on top
        lua.pushValue(staging);
    }

    /// Copy every key of the staging table on top of the stack into `_G`.
    /// The copy is raw, so a `__newindex` the rules put on `_G` does not
    /// fire. The caller restores the stack top.
    fn mergeStaging(self: *LuaEngine) void {
        const lua = self.lua;
        const staging = lua.getTop();
        lua.pushGlobalTable();
        const globals = lua.getTop();
        lua.pushNil();
        while (lua.next(staging)) {
            lua.pushValue(-2);
            lua.pushValue(-2);
            lua.setTableRaw(globals);
            lua.pop(1);
        }
    }

    /// Fill `diag` with a failed handler check.
    fn checkFailed(diag: *LoadDiag, comptime fmt: []const u8, args: anytype) error{LuaError} {
        var buf: [std.fs.max_path_bytes + 128]u8 = undefined;
        diag.set(std.fmt.bufPrint(&buf, fmt, args) catch "rules handler check failed");
        return error.LuaError;
    }

    /// Copy the error message on top of the stack into `diag`.
    fn loadFailed(self: *LuaEngine, diag: *LoadDiag) error{LuaError} {
        diag.set(self.lua.toString(-1) catch "(no error message)");
        return error.LuaError;
    }

    /// Synchronous, non-coroutine-multiplexed convenience wrapper around
    /// startHandler for `on_message`. Test-facing only: the production worker
    /// drives the engine via startHandler/resumeHandler directly (worker.zig) so
    /// yielding rules run on the io_pool. Here a rule that yields cannot be
    /// serviced (no io_pool wired), so callOnMessage tears it down and returns an
    /// empty action list. Retained (and `pub`) as the tested single-shot entry
    /// point; there is no production caller.
    pub fn callOnMessage(
        self:      *LuaEngine,
        allocator: std.mem.Allocator,
        body:      []const u8,
    ) ![]types.ApiCall {
        const outcome = try self.startHandler(body, 0, 0, allocator, "on_message", null);
        switch (outcome) {
            .done    => |actions| return actions,
            .yielded => |y| {
                switch (y.pending_job) {
                    .io           => |job|  io_pool.freeIoJob(job, allocator),
                    .tracked_send => |call| types.freeApiCall(call, allocator),
                }
                teardownCoro(self.lua, y.handle);
                log.warn("callOnMessage: rule called a yield-ing function — no io_pool wired", .{});
                return try allocator.alloc(types.ApiCall, 0);
            },
            .err => return try allocator.alloc(types.ApiCall, 0),
        }
    }

    /// Start a new coroutine handler for `body`.
    /// Creates a child Lua thread, decodes the JSON body, calls the first resumeThread.
    /// Returns CoroOutcome.done (fast path — no yield), .yielded, or .err.
    ///
    /// `handler` is the name of the Lua global to call (e.g. "on_message",
    /// "on_schedule"). When `extra_int` is non-null it is pushed as a second Lua
    /// argument after the decoded body table (nargs becomes 2).
    pub fn startHandler(
        self:      *LuaEngine,
        body:      []const u8,
        coro_id:   u32,
        worker_id: u8,
        allocator: std.mem.Allocator,
        handler:   [:0]const u8,
        extra_int: ?i64,
    ) !CoroOutcome {
        const main = self.lua;

        // Create child thread and pin it in the registry so GC can't collect it.
        const thread = main.newThread();    // pushes thread on main stack
        const lua_ref = main.ref(ziglua.registry_index); // pops, stores, returns ref

        const handle = CoroHandle{
            .thread    = thread,
            .lua_ref   = lua_ref,
            .coro_id   = coro_id,
            .worker_id = worker_id,
        };

        // Initialise per-coroutine emit accumulator (registry[thread] = {}).
        lua_api.beginEmitBatch(thread);

        // Push the selected handler. A missing or non-function handler logs and
        // returns .err (the caller treats .err as a completed no-op).
        const fn_type = thread.getGlobal(handler);
        if (fn_type != .function) {
            thread.pop(1);
            if (fn_type == .nil) {
                log.warn("{s} not found", .{handler});
            } else {
                log.warn("{s} is not a function", .{handler});
            }
            teardownCoro(main, handle);
            return .err;
        }

        // Decode JSON body → Lua table (the first handler argument).
        serializer.jsonToLuaTable(thread, body, allocator) catch |e| {
            // Malformed external input (the server point-scans only for the
            // routing user_id, so a well-formed-prefix/garbage-suffix body
            // reaches here). Expected at a trust boundary, not an internal
            // fault — warn, not err.
            log.warn("startHandler: body decode failed: {s}", .{@errorName(e)});
            thread.pop(1); // pop handler
            teardownCoro(main, handle);
            return .err;
        };

        // Optional second argument (the schedule id for on_schedule).
        var nargs: i32 = 1;
        if (extra_int) |v| {
            thread.pushInteger(@intCast(v));
            nargs = 2;
        }

        // Set per-resume instruction cap.
        thread.setHook(ziglua.wrap(hookCountLimit), .{ .count = true }, INSTRUCTION_CAP);

        // First resume: call handler(body_table[, extra_int]).
        var nres: i32 = 0;
        const status = thread.resumeThread(main, nargs, &nres) catch |e| {
            logResumeError(main, thread, handler, e);
            teardownCoro(main, handle);
            return .err;
        };

        return self.processResume(handle, main, thread, status, nres, allocator);
    }

    /// Resume a parked coroutine with `result`. `job` is the I/O job the
    /// coroutine parked on, or null for a tracked send; resumeHandler frees its
    /// payload (io_pool is done with it by the time this is called).
    pub fn resumeHandler(
        self:      *LuaEngine,
        handle:    CoroHandle,
        result:    io_pool.IoResult,
        job:       ?io_pool.IoJob,
        allocator: std.mem.Allocator,
    ) !CoroOutcome {
        const main = self.lua;
        const thread = handle.thread;

        if (job) |j| {
            io_pool.freeIoJob(j, allocator);
            pushIoResult(thread, result);
        } else {
            pushTrackedSendResult(thread, result);
        }

        // Reset instruction cap for this resume.
        thread.setHook(ziglua.wrap(hookCountLimit), .{ .count = true }, INSTRUCTION_CAP);

        var nres: i32 = 0;
        const status = thread.resumeThread(main, 1, &nres) catch |e| {
            logResumeError(main, thread, "resumed handler", e);
            teardownCoro(main, handle);
            return .err;
        };

        return self.processResume(handle, main, thread, status, nres, allocator);
    }

    /// Shared post-resumeThread logic: collect actions on .ok, read pending job on .yield.
    fn processResume(
        self:      *LuaEngine,
        handle:    CoroHandle,
        main:      *Lua,
        thread:    *Lua,
        status:    ziglua.ResumeStatus,
        nres:      i32,
        allocator: std.mem.Allocator,
    ) !CoroOutcome {
        switch (status) {
            .ok => {
                defer main.unref(ziglua.registry_index, handle.lua_ref);

                var list: std.ArrayListUnmanaged(types.ApiCall) = .empty;
                errdefer {
                    for (list.items) |c| types.freeApiCall(c, allocator);
                    list.deinit(allocator);
                }

                const store: ?*const tg_schema.SchemaStore =
                    if (self.schema_slot) |s| s.get() else null;

                // Emit batch first.
                lua_api.pushEmitBatch(thread);
                errdefer thread.pop(1); // pop on OOM before returning error
                try appendApiCalls(thread, thread.getTop(), allocator, &list, store, self.validation);
                thread.pop(1); // pop on success so return-list uses correct stack top

                // Then the return-list.
                if (nres > 1) {
                    log.warn("on_message returned {d} values; only the last is collected", .{nres});
                }
                if (nres > 0) {
                    try appendApiCalls(thread, thread.getTop(), allocator, &list, store, self.validation);
                    thread.pop(@intCast(nres));
                }

                return .{ .done = try list.toOwnedSlice(allocator) };
            },
            .yield => {
                var pj = self.apiCtxPendingJob() orelse {
                    log.err("coroutine yielded but pending_job is null (coro_id={d})", .{handle.coro_id});
                    teardownCoro(main, handle);
                    return .err;
                };
                switch (pj) {
                    .io => |*job| {
                        job.worker_id = handle.worker_id;
                        job.coro_id   = handle.coro_id;
                    },
                    .tracked_send => |*call| {
                        if (call.tracking) |*t| {
                            t.worker_id = handle.worker_id;
                            t.coro_id   = handle.coro_id;
                        }
                    },
                }
                return .{ .yielded = .{ .handle = handle, .pending_job = pj } };
            },
        }
    }

    /// Read and clear ApiCtx.pending_job.
    fn apiCtxPendingJob(self: *LuaEngine) ?lua_api.PendingJob {
        const ctx = lua_api.getCtx(self.lua);
        const pj = ctx.pending_job;
        ctx.pending_job = null;
        return pj;
    }
};

// ---------------------------------------------------------------------------
// pushIoResult — translate an IoResult into a Lua value on the thread's stack
// ---------------------------------------------------------------------------

/// Push one Lua value representing an IoResult onto the thread stack.
/// For http: pushes {status=N, body="..."}
/// For proc: pushes {exit_code=N, stdout="..."}
/// For err:  pushes a combined table {status=0, body=msg, exit_code=-1, stdout=msg}
fn pushIoResult(thread: *Lua, result: io_pool.IoResult) void {
    switch (result.outcome) {
        .http => |h| {
            thread.createTable(0, 3);
            thread.pushInteger(@intCast(h.status));
            thread.setField(-2, "status");
            _ = thread.pushString(h.body);
            thread.setField(-2, "body");

            // headers subtable: verbatim server names as keys, case-insensitive
            // lookup via the shared metatable. setTable (not setField) because
            // names are not NUL-terminated.
            thread.createTable(0, @intCast(h.headers.len));
            for (h.headers) |hdr| {
                _ = thread.pushString(hdr.name);  // key
                _ = thread.pushString(hdr.value); // value
                thread.setTable(-3);
            }
            lua_api.attachHeaderMetatable(thread);
            thread.setField(-2, "headers");
        },
        .proc => |p| {
            thread.createTable(0, 2);
            thread.pushInteger(@intCast(p.exit_code));
            thread.setField(-2, "exit_code");
            _ = thread.pushString(p.stdout);
            thread.setField(-2, "stdout");
        },
        .send => |s| {
            thread.pushInteger(s.message_id);
        },
        .err => |msg| {
            thread.createTable(0, 5);
            thread.pushInteger(0);
            thread.setField(-2, "status");
            _ = thread.pushString(msg);
            thread.setField(-2, "body");
            thread.pushInteger(-1);
            thread.setField(-2, "exit_code");
            _ = thread.pushString(msg);
            thread.setField(-2, "stdout");

            // Stable, empty headers table (same shape as the .http arm) so
            // rules can index resp.headers unconditionally on transport errors.
            thread.createTable(0, 0);
            lua_api.attachHeaderMetatable(thread);
            thread.setField(-2, "headers");
        },
    }
}

fn pushTrackedSendResult(thread: *Lua, result: io_pool.IoResult) void {
    switch (result.outcome) {
        .send => |s| thread.pushInteger(s.message_id),
        .err  => |msg| _ = thread.pushString(msg),
        else  => _ = thread.pushString("unexpected result type for tracked send"),
    }
}

// ---------------------------------------------------------------------------
// ApiCall parsing — { method, params } Lua tables → types.ApiCall
// ---------------------------------------------------------------------------

/// Parse one `{ method = "...", params = {...} }` Lua table (at absolute
/// `table_idx`) into an ApiCall.  `method` is required; `params` is optional.
/// When `mode != .off` and `schema` is non-null, params are schema-validated.
/// lua_api.buildApiCall builds the payload (JSON vs multipart).
fn parseOneApiCall(
    lua:       *Lua,
    table_idx: i32,
    schema:    ?*const tg_schema.SchemaStore,
    mode:      types.ValidationMode,
) !types.ApiCall {
    // ── method (required string) ──────────────────────────────────────────
    _ = lua.getField(table_idx, "method");
    const method_tmp = lua.toString(-1) catch {
        lua.pop(1);
        return error.InvalidApiCall;
    };
    lua.pop(1);

    // ── params value on the stack ─────────────────────────────────────────
    _ = lua.getField(table_idx, "params");
    const params_idx = lua.getTop();
    defer lua.pop(1); // always pop params

    // ── schema validation ─────────────────────────────────────────────────
    if (mode != .off) {
        if (schema) |store| {
            tg_schema.validate(store, lua, params_idx, method_tmp) catch |verr| {
                if (mode == .strict) {
                    return error.Validation;
                }
                log.warn(
                    "api call '{s}' failed validation: {s} — sending anyway",
                    .{ method_tmp, @errorName(verr) },
                );
            };
        }
    }

    // ── params present but not a table and not nil → reject ──────────────
    if (!lua.isTable(params_idx) and !lua.isNil(params_idx)) {
        return error.InvalidApiCall;
    }

    // ── delegate to buildApiCall (JSON or multipart) ──────────────────────
    const ctx = lua_api.getCtx(lua);
    return lua_api.buildApiCall(lua, params_idx, method_tmp, ctx);
}

/// Iterate a Lua array-table of `{ method, params }` entries (at `table_idx`)
/// and append each parsed ApiCall to `list`.  Malformed entries — and, in
/// strict mode, entries that fail schema validation — are logged and skipped.
fn appendApiCalls(
    lua: *Lua,
    table_idx: i32,
    allocator: std.mem.Allocator,
    list: *std.ArrayListUnmanaged(types.ApiCall),
    schema: ?*const tg_schema.SchemaStore,
    mode: types.ValidationMode,
) !void {
    if (!lua.isTable(table_idx)) return;

    const n = lua.lenRaw(table_idx);
    var i: ziglua.Integer = 1;
    while (i <= @as(ziglua.Integer, @intCast(n))) : (i += 1) {
        const pre = lua.getTop();
        _ = lua.getIndexRaw(table_idx, i);
        if (lua.isTable(-1)) {
            const abs = lua.getTop();
            if (parseOneApiCall(lua, abs, schema, mode)) |call| {
                list.append(allocator, call) catch {
                    types.freeApiCall(call, allocator);
                    lua.setTop(pre);
                    return error.OutOfMemory;
                };
            } else |err| {
                log.warn("skipping api call {d}: {s}", .{ i, @errorName(err) });
            }
        }
        // Restore to exactly pre-rawGetIndex depth regardless of what
        // parseOneApiCall may have left on the stack after an error return.
        lua.setTop(pre);
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;
const state_store = @import("state_store.zig");
const tmpDbPath = @import("test_util.zig").tmpDbPath;

/// Default test ApiCtx for `db`: 50 MB file cap, 1 MB JSON cap, testing allocator.
fn testCtx(db: *state_store.StateStore) lua_api.ApiCtx {
    return .{ .db = db, .allocator = testing.allocator, .io = testing.io, .max_file_bytes = 52428800, .json_max_bytes = 1048576 };
}

test "sandbox: io/os/require/dofile/loadfile are gone; math/string/table/utf8 work" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var engine = try LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();

    // Dangerous libs must NOT be available.
    try testing.expectError(error.LuaError, engine.loadString("io.open('x','r')"));
    try testing.expectError(error.LuaError, engine.loadString("os.execute('echo hi')"));
    try testing.expectError(error.LuaError, engine.loadString("require('io')"));
    try testing.expectError(error.LuaError, engine.loadString("package.loadlib('x', 'y')"));
    try testing.expectError(error.LuaError, engine.loadString("debug.getregistry()"));

    // init() nils dofile and loadfile after openBase: the globals read back
    // nil, and calling one is a runtime error.
    try testing.expectError(error.LuaError, engine.loadString("dofile('x')"));
    try testing.expectError(error.LuaError, engine.loadString("loadfile('x')"));
    try engine.loadString("assert(dofile == nil); assert(loadfile == nil)");

    // Safe libs must work.
    try engine.loadString("return math.floor(1.5)");
    try engine.loadString("return string.upper('hello')");
    try engine.loadString("local t = {}; table.insert(t,1); return t[1]");
    try engine.loadString("return utf8.len('hello')");
    try engine.loadString("assert(load('return 1')() == 1)");
}

test "a syntax error, a runtime error or an undecodable body leaves the engine usable" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var engine = try LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();

    // A syntax error fails the load.
    try testing.expectError(error.LuaError, engine.loadString("function ("));

    // A runtime error in on_message is logged and yields no calls.
    try engine.loadString(
        \\function on_message(u)
        \\  error("boom")
        \\end
    );
    const actions = try engine.callOnMessage(testing.allocator, "{\"update_id\":4}");
    defer types.freeApiCalls(actions, testing.allocator);
    try testing.expectEqual(@as(usize, 0), actions.len);

    // The server only scans a body for user_id, so a body nested past the
    // decode limit, or one with duplicate keys, reaches the engine. Decoding
    // fails, and the update yields no calls.
    const deep = "{\"a\":{\"a\":{\"a\":{\"a\":{\"a\":{\"a\":{\"a\":{\"a\":{\"a\":1}}}}}}}}}"; // 9 levels
    for ([_][]const u8{ deep, "{\"update_id\":1,\"update_id\":2}" }) |body| {
        const none = try engine.callOnMessage(testing.allocator, body);
        defer types.freeApiCalls(none, testing.allocator);
        try testing.expectEqual(@as(usize, 0), none.len);
    }

    // Replacing the function with a good one works; the next call succeeds.
    try engine.loadString(
        \\function on_message(u)
        \\  return { { method = "sendMessage", params = { chat_id = 5, text = "ok" } } }
        \\end
    );
    const actions2 = try engine.callOnMessage(testing.allocator, "{\"update_id\":5}");
    defer types.freeApiCalls(actions2, testing.allocator);
    try testing.expectEqual(@as(usize, 1), actions2.len);
}

/// Load `src` into `engine` through loadBuffer(), named rules.lua.
fn loadRules(engine: *LuaEngine, src: []const u8, diag: *LoadDiag) !void {
    return engine.loadBuffer(src, "rules.lua", diag);
}

/// Load `src` as rules.lua through loadBuffer() on a fresh engine, expect the
/// load to fail, and leave the error text in `diag`.
fn loadBufferFailure(src: []const u8, diag: *LoadDiag) !void {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var engine = try LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();
    try testing.expectError(error.LuaError, loadRules(&engine, src, diag));
}

fn expectContains(haystack: []const u8, needle: []const u8) !void {
    if (std.mem.find(u8, haystack, needle) == null) {
        std.debug.print("expected \"{s}\" in: {s}\n", .{ needle, haystack });
        return error.TestExpectedContains;
    }
}

test "loadBuffer: a syntax error names the file, the line and the parser message" {
    var diag: LoadDiag = .{};
    try loadBufferFailure("x = = 1\n", &diag);
    try expectContains(diag.text(), "rules.lua:1:");
    try expectContains(diag.text(), "unexpected symbol near '='");
}

test "loadBuffer: a top-level runtime error carries its message and a traceback" {
    var diag: LoadDiag = .{};
    try loadBufferFailure("error(\"load-boom\")\n", &diag);
    try expectContains(diag.text(), "load-boom");
    try expectContains(diag.text(), "stack traceback");
}

test "loadBuffer: a non-string error object still yields text" {
    var diag: LoadDiag = .{};
    try loadBufferFailure("error({})\n", &diag);
    try expectContains(diag.text(), "(error object is a table value)");
}

test "loadBuffer: an error object with __tostring yields its text" {
    var diag: LoadDiag = .{};
    try loadBufferFailure(
        "error(setmetatable({}, { __tostring = function() return \"custom-err\" end }))\n",
        &diag,
    );
    try expectContains(diag.text(), "custom-err");
}

test "loadBuffer: a file without on_message fails; a misspelled one names the handler" {
    var diag: LoadDiag = .{};
    try loadBufferFailure("x = 1\n", &diag);
    try expectContains(diag.text(), "rules define no on_message function");
    try loadBufferFailure("function on_mesage() end\n", &diag);
    try expectContains(diag.text(), "on_mesage looks like a misspelled on_message");
}

test "loadBuffer: misspelled handlers next to a valid on_message, and non-function handlers, fail" {
    const ok = "function on_message() end\n";
    inline for (.{
        .{ "on_shedule", "on_schedule" }, .{ "On_Schedule", "on_schedule" }, .{ "onschedule", "on_schedule" },
        .{ "on_mesage", "on_message" },   .{ "onmessage", "on_message" },     .{ "On_Message", "on_message" },
        .{ "on_mesasge", "on_message" },
    }) |c| {
        var diag: LoadDiag = .{};
        try loadBufferFailure(ok ++ "function " ++ c[0] ++ "() end\n", &diag);
        try expectContains(diag.text(), c[0] ++ " looks like a misspelled " ++ c[1]);
    }
    var diag: LoadDiag = .{};
    try loadBufferFailure(ok ++ "on_schedule = 5\n", &diag);
    try expectContains(diag.text(), "on_schedule is a number, not a function");
    // A non-string key in the staging table is skipped, not converted.
    try loadBufferFailure("_ENV[1] = function() end\n", &diag);
    try expectContains(diag.text(), "rules define no on_message function");
}

test "loadBuffer: helpers named on_* load; _G.on_message loads; a failed check keeps the old rules" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var engine = try LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();
    var diag: LoadDiag = .{};

    try loadRules(&engine,
        \\function on_message() return 1 end
        \\function on_start() end
        \\function on_help() end
    , &diag);
    try engine.loadString("assert(on_message() == 1 and on_start and on_help)");

    try loadRules(&engine, "_G.on_message = function() return 2 end\n", &diag);
    try engine.loadString("assert(on_message() == 2)");

    try testing.expectError(error.LuaError,
        loadRules(&engine, "keep = 1\nfunction on_mesage() end\n", &diag));
    try engine.loadString("assert(on_message() == 2); assert(keep == nil)");

    // The old `on_message` in `_G` does not stand in for one the file lacks.
    try testing.expectError(error.LuaError, loadRules(&engine, "keep = 1\n", &diag));
    try expectContains(diag.text(), "rules define no on_message function");
    try engine.loadString("assert(on_message() == 2); assert(keep == nil)");
}

test "loadBuffer: a chunk nested past the parser's C-stack limit fails with text" {
    // The parser raises "C stack overflow", with no file position, as
    // `LUA_ERRRUN` from luaL_loadfilex(): a status the load reports like any
    // other.
    const open: [300]u8 = @splat('(');
    const close: [300]u8 = @splat(')');
    const src = "x = " ++ open ++ "1" ++ close ++ "\n";
    var diag: LoadDiag = .{};
    try loadBufferFailure(src, &diag);
    try expectContains(diag.text(), "C stack overflow");
}

test "loadBuffer: a BOM and a shebang line are skipped; line numbers hold" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var engine = try LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();
    var diag: LoadDiag = .{};

    try loadRules(&engine, "\xEF\xBB\xBFfunction on_message() end\n", &diag);
    try loadRules(&engine, "\xEF\xBB\xBF#!/usr/bin/lua\nfunction on_message() end\n", &diag);
    try loadRules(&engine, "#!/usr/bin/lua\nfunction on_message() return 3 end\n", &diag);
    try engine.loadString("assert(on_message() == 3)");

    try loadBufferFailure("#!/usr/bin/lua\nfunction on_message() end\nx = = 1\n", &diag);
    try expectContains(diag.text(), "rules.lua:3:");
    try loadBufferFailure("#!/usr/bin/lua", &diag);
    try expectContains(diag.text(), "rules define no on_message function");
    try loadBufferFailure("\xEF\xBB\xBF", &diag);
    try expectContains(diag.text(), "rules define no on_message function");
}

test "loadBuffer: the chunk is named after the path" {
    var diag: LoadDiag = .{};
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var engine = try LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();
    try testing.expectError(error.LuaError, engine.loadBuffer("x = = 1\n", "dir/rules.lua", &diag));
    try expectContains(diag.text(), "dir/rules.lua:1:");
}

test "loadBuffer: an over-long error message is cut and marked" {
    var diag: LoadDiag = .{};
    try loadBufferFailure("error(string.rep(\"x\", 4000))\n", &diag);
    try testing.expectEqual(LOAD_DIAG_BYTES, diag.len);
    try testing.expectStringEndsWith(diag.text(), " [truncated]");
}

test "LoadDiag cuts an over-long message on a UTF-8 character boundary" {
    // One ASCII byte, then two-byte characters: the byte cut at
    // `LOAD_DIAG_BYTES - TRUNCATED_MARK.len` falls inside a character.
    var msg: [1201]u8 = undefined;
    msg[0] = 'a';
    var i: usize = 1;
    while (i < msg.len) : (i += 2) @memcpy(msg[i..][0..2], "я");
    var diag: LoadDiag = .{};
    diag.set(&msg);
    try testing.expect(std.unicode.utf8ValidateSlice(diag.text()));
    try testing.expectStringEndsWith(diag.text(), " [truncated]");
}

test "loads leave the main stack top unchanged" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var engine = try LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();
    const top = engine.lua.getTop();
    for (0..3) |_| {
        var diag: LoadDiag = .{};
        try engine.loadBuffer("function on_message() end\nlocal M = {}\nreturn M\n", "module.lua", &diag);
        try testing.expectEqual(top, engine.lua.getTop());
        try engine.loadString("return 1, 2, 3");
        try testing.expectEqual(top, engine.lua.getTop());
        try testing.expectError(error.LuaError, engine.loadString("error('x')"));
        try testing.expectEqual(top, engine.lua.getTop());
        try testing.expectError(error.LuaError, engine.loadBuffer("x = = 1\n", "rules.lua", &diag));
        try testing.expectEqual(top, engine.lua.getTop());
    }
}

test "a load that raises leaves every global it assigned unchanged" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var engine = try LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();

    try engine.loadString("a = 1; function on_message() return 'old' end");
    try testing.expectError(error.LuaError, engine.loadString(
        "a = 2; b = 3; function on_message() return 'new' end; error('half')"));
    try engine.loadString("assert(a == 1); assert(b == nil); assert(on_message() == 'old')");
}

test "a top-level `x = nil` does not delete an old global" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var engine = try LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();

    try engine.loadString("x = 1");
    try engine.loadString("x = nil");
    try engine.loadString("assert(x == 1)");
}

test "functions defined by a load read and write _G afterwards" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var engine = try LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();

    // Closures share the chunk's `_ENV` upvalue, so resetting it reaches them.
    try engine.loadString("function bump() hits = (hits or 0) + 1 end");
    try engine.loadString("bump(); bump(); assert(rawget(_G, 'hits') == 2)");
    // The reset also runs after a failed load: a function that escaped
    // through `_G` writes its globals to `_G`, not to the dropped staging table.
    try testing.expectError(error.LuaError, engine.loadString(
        "_G.esc = function() esc_hits = 1 end; error('half')"));
    try engine.loadString("esc(); assert(rawget(_G, 'esc_hits') == 1)");
}

test "the merge bypasses a __newindex the rules put on _G" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var engine = try LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();

    try engine.loadString("setmetatable(_G, { __newindex = function() error('strict') end })");
    try engine.loadString("y = 5");
    try engine.loadString("assert(rawget(_G, 'y') == 5)");
}

test "a load that reassigns _G does not break the next load" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var engine = try LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();

    // The engine takes `_G` from the registry, not from the global name.
    try engine.loadString("_G = {}");
    try engine.loadString("z = 7");
    try engine.loadString("assert(z == 7)");
}

test "editDistance counts insert, delete, substitute and adjacent swap as one" {
    try testing.expectEqual(@as(usize, 0), editDistance("on_message", "on_message"));
    try testing.expectEqual(@as(usize, 1), editDistance("on_mesage", "on_message"));   // delete
    try testing.expectEqual(@as(usize, 1), editDistance("on_messsage", "on_message")); // insert
    try testing.expectEqual(@as(usize, 1), editDistance("on_massage", "on_message"));  // substitute
    try testing.expectEqual(@as(usize, 1), editDistance("on_mesasge", "on_message"));  // swap
    try testing.expectEqual(@as(usize, 5), editDistance("on_start", "on_message"));
}

test "misspelledHandler names the handler a near miss looks like" {
    for ([_][]const u8{ "on_mesage", "onmessage", "On_Message", "on_mesasge" }) |n|
        try testing.expectEqualStrings("on_message", misspelledHandler(n).?);
    try testing.expectEqualStrings("on_schedule", misspelledHandler("on_shedule").?);
    for ([_][]const u8{ "on_message", "on_schedule", "on_start", "on_help", "bump" }) |n|
        try testing.expect(misspelledHandler(n) == null);
    const long: [200]u8 = @splat('x');
    try testing.expect(misspelledHandler(&long) == null);
}

// ---------------------------------------------------------------------------
// Generic { method, params } engine path
//
// `luaTableToJson` iterates Lua tables in unspecified key order, so body
// assertions parse the JSON or test by substring — never byte-compare.
// ---------------------------------------------------------------------------

/// Parse an ApiCall body and assert its `chat_id` and `text` fields.
fn expectMsgBody(body: []const u8, chat_id: i64, text: []const u8) !void {
    const Body = struct { chat_id: i64, text: []const u8 };
    const p = try std.json.parseFromSlice(Body, testing.allocator, body, .{
        .ignore_unknown_fields = true,
    });
    defer p.deinit();
    try testing.expectEqual(chat_id, p.value.chat_id);
    try testing.expectEqualStrings(text, p.value.text);
}

test "on_message receives a decoded Lua table with nested access" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var engine = try LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();

    // Reads a plain field, a sibling field, and a deeply nested array element.
    try engine.loadString(
        \\function on_message(u)
        \\  local t  = u.message.text
        \\  local d  = u.callback_query.data
        \\  local kb = u.callback_query.message.reply_markup.inline_keyboard[1][2].text
        \\  return { { method = "probe", params = { a = t, b = d, c = kb } } }
        \\end
    );

    const body =
        \\{"message":{"text":"MT"},"callback_query":{"data":"CD","message":{"reply_markup":{"inline_keyboard":[[{"text":"B1"},{"text":"B2"}]]}}}}
    ;
    const actions = try engine.callOnMessage(testing.allocator, body);
    defer types.freeApiCalls(actions, testing.allocator);

    try testing.expectEqual(@as(usize, 1), actions.len);
    try testing.expectEqualStrings("probe", actions[0].method);

    const Fields = struct { a: []const u8, b: []const u8, c: []const u8 };
    const p = try std.json.parseFromSlice(Fields, testing.allocator, actions[0].payload.json, .{});
    defer p.deinit();
    try testing.expectEqualStrings("MT", p.value.a);
    try testing.expectEqualStrings("CD", p.value.b);
    try testing.expectEqualStrings("B2", p.value.c);
}

test "return-list — six method shapes parse to ApiCalls" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var engine = try LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();

    try engine.loadString(
        \\function on_message(u)
        \\  return {
        \\    { method = "sendMessage",            params = { chat_id = 1, text = "m" } },
        \\    { method = "editMessageText",        params = { chat_id = 1, message_id = 2, text = "e", parse_mode = "HTML" } },
        \\    { method = "editMessageReplyMarkup", params = { chat_id = 1, message_id = 2, reply_markup = { inline_keyboard = { { { text = "B", callback_data = "d" } } } } } },
        \\    { method = "answerCallbackQuery",    params = { callback_query_id = "cq" } },
        \\    { method = "deleteMessage",          params = { chat_id = 1, message_id = 2 } },
        \\    { method = "sendDice",               params = { chat_id = 1 } },
        \\  }
        \\end
    );

    const actions = try engine.callOnMessage(testing.allocator, "{}");
    defer types.freeApiCalls(actions, testing.allocator);

    try testing.expectEqual(@as(usize, 6), actions.len);
    try testing.expectEqualStrings("sendMessage", actions[0].method);
    try testing.expectEqualStrings("editMessageText", actions[1].method);
    try testing.expectEqualStrings("editMessageReplyMarkup", actions[2].method);
    try testing.expectEqualStrings("answerCallbackQuery", actions[3].method);
    try testing.expectEqualStrings("deleteMessage", actions[4].method);
    try testing.expectEqualStrings("sendDice", actions[5].method);

    // Bodies carry the expected fields (key order from luaTableToJson is
    // unspecified — assert by substring, or parse for the {chat_id,text} shape).
    try expectMsgBody(actions[0].payload.json, 1, "m"); // sendMessage chat_id+text
    try testing.expect(std.mem.find(u8, actions[1].payload.json, "\"parse_mode\":\"HTML\"") != null);
    try testing.expect(std.mem.find(u8, actions[1].payload.json, "\"message_id\":2") != null);
    try testing.expect(std.mem.find(u8, actions[2].payload.json, "\"callback_data\":\"d\"") != null);
    try testing.expect(std.mem.find(u8, actions[2].payload.json, "\"inline_keyboard\"") != null);
    try testing.expect(std.mem.find(u8, actions[3].payload.json, "\"callback_query_id\":\"cq\"") != null);
    // deleteMessage carries chat_id and message_id (no text field).
    try testing.expect(std.mem.find(u8, actions[4].payload.json, "\"chat_id\":1") != null);
    try testing.expect(std.mem.find(u8, actions[4].payload.json, "\"message_id\":2") != null);
    try testing.expect(std.mem.find(u8, actions[5].payload.json, "\"chat_id\":1") != null);
}

test "bot.emit calls precede the return-list, in call order" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var engine = try LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();

    try engine.loadString(
        \\function on_message(u)
        \\  bot.emit{ method = "sendMessage", params = { chat_id = 1, text = "e1" } }
        \\  bot.emit{ method = "sendMessage", params = { chat_id = 2, text = "e2" } }
        \\  return { { method = "sendMessage", params = { chat_id = 3, text = "r1" } } }
        \\end
    );

    const actions = try engine.callOnMessage(testing.allocator, "{}");
    defer types.freeApiCalls(actions, testing.allocator);

    try testing.expectEqual(@as(usize, 3), actions.len);
    try expectMsgBody(actions[0].payload.json, 1, "e1"); // emit #1
    try expectMsgBody(actions[1].payload.json, 2, "e2"); // emit #2
    try expectMsgBody(actions[2].payload.json, 3, "r1"); // return-list
}

// ── schema validation ────────────────────────────────────────────────────────

/// Fixture: sendMessage requires chat_id (Integer|String) and text (String).
const SCHEMA_FIX =
    \\{"methods":{"sendMessage":{"fields":[
    \\  {"name":"chat_id","types":["Integer","String"],"required":true},
    \\  {"name":"text","types":["String"],"required":true}
    \\]}},"types":{}}
;

test "validation mode governs both bot.emit and the return-list" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);

    var slot = tg_schema.SchemaSlot.init(testing.allocator, testing.io);
    defer slot.deinit();
    slot.install(try tg_schema.SchemaStore.fromSlice(testing.allocator, SCHEMA_FIX));

    // off and warn keep an invalid return-list call; strict drops it.
    {
        const cases = .{
            .{ types.ValidationMode.off, @as(usize, 1) },
            .{ types.ValidationMode.warn, @as(usize, 1) },
            .{ types.ValidationMode.strict, @as(usize, 0) },
        };
        inline for (cases) |c| {
            var engine = try LuaEngine.init(testing.allocator, &ctx);
            defer engine.deinit();
            engine.setValidation(&slot, c[0]);
            try engine.loadString(
                \\function on_message(u)
                \\  return { { method = "sendMessage", params = { chat_id = 1 } } }
                \\end
            ); // invalid: required `text` missing
            const actions = try engine.callOnMessage(testing.allocator, "{}");
            defer types.freeApiCalls(actions, testing.allocator);
            try testing.expectEqual(c[1], actions.len);
        }
    }
    // An empty slot under strict mode validates nothing: no schema, no drop.
    {
        var empty = tg_schema.SchemaSlot.init(testing.allocator, testing.io);
        defer empty.deinit();
        var engine = try LuaEngine.init(testing.allocator, &ctx);
        defer engine.deinit();
        engine.setValidation(&empty, .strict);
        try engine.loadString(
            \\function on_message(u)
            \\  return { { method = "sendMessage", params = { chat_id = 1 } } }
            \\end
        );
        const actions = try engine.callOnMessage(testing.allocator, "{}");
        defer types.freeApiCalls(actions, testing.allocator);
        try testing.expectEqual(@as(usize, 1), actions.len);
    }
    // strict validates both the emit path and the return-list; of three calls
    // only the one valid emit survives.
    {
        var engine = try LuaEngine.init(testing.allocator, &ctx);
        defer engine.deinit();
        engine.setValidation(&slot, .strict);
        try engine.loadString(
            \\function on_message(u)
            \\  bot.emit{ method = "sendMessage", params = { chat_id = 1 } }            -- invalid
            \\  bot.emit{ method = "sendMessage", params = { chat_id = 1, text = "k" } } -- valid
            \\  return { { method = "sendMessage", params = { chat_id = 2 } } }          -- invalid
            \\end
        );
        const actions = try engine.callOnMessage(testing.allocator, "{}");
        defer types.freeApiCalls(actions, testing.allocator);
        try testing.expectEqual(@as(usize, 1), actions.len);
        try expectMsgBody(actions[0].payload.json, 1, "k");
    }
}

// ── coroutine engine tests ───────────────────────────────────────────────────

test "infinite loop and runaway recursion abort; a bounded heavy loop does not" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var engine = try LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();

    try engine.loadString(
        \\function on_message(u)
        \\  if u.forever then while true do end end
        \\  if u.recurse then local function f() return 1 + f() end f() end
        \\  local s = 0
        \\  for i = 1, 1000000 do s = s + i end
        \\  return { { method = "result", params = { n = s } } }
        \\end
    );

    switch (try engine.startHandler("{\"forever\":true}", 1, 0, testing.allocator, "on_message", null)) {
        .err => {},
        else => return error.ExpectedError,
    }
    // Non-tail recursion overflows the Lua stack: a Lua error, not a crash.
    switch (try engine.startHandler("{\"recurse\":true}", 3, 0, testing.allocator, "on_message", null)) {
        .err => {},
        else => return error.ExpectedError,
    }
    // The engine survives the abort; a million iterations in one resume finish.
    switch (try engine.startHandler("{}", 2, 0, testing.allocator, "on_message", null)) {
        .done => |actions| {
            defer types.freeApiCalls(actions, testing.allocator);
            try testing.expectEqual(@as(usize, 1), actions.len);
            try testing.expectEqualStrings("result", actions[0].method);
        },
        else => return error.FalselyAborted,
    }
}

test "startHandler dispatches on_schedule with payload and id" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var engine = try LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();

    try engine.loadString(
        \\function on_schedule(payload, id)
        \\  return { { method = "noteId", params = { got = id, n = payload.n } } }
        \\end
    );

    const outcome = try engine.startHandler("{\"n\":5}", 0, 0, testing.allocator, "on_schedule", @as(?i64, 77));
    switch (outcome) {
        .done => |actions| {
            defer {
                for (actions) |a| types.freeApiCall(a, testing.allocator);
                testing.allocator.free(actions);
            }
            try testing.expectEqual(@as(usize, 1), actions.len);
            try testing.expectEqualStrings("noteId", actions[0].method);
            try testing.expect(std.mem.find(u8, actions[0].payload.json, "\"got\":77") != null);
            try testing.expect(std.mem.find(u8, actions[0].payload.json, "\"n\":5") != null);
        },
        else => return error.UnexpectedOutcome,
    }
}

/// Copy into `buf` the keys "k1".."k64", inserted in that order into a fresh
/// table, joined in the order `pairs` visits them. The order follows the
/// state's string hashes, so it follows the state's seed.
fn keyOrder(engine: *LuaEngine, buf: []u8) ![]const u8 {
    try engine.loadString(
        \\local t = {}
        \\for i = 1, 64 do t["k" .. i] = true end
        \\local keys = {}
        \\for k in pairs(t) do keys[#keys + 1] = k end
        \\order = table.concat(keys, ",")
    );
    _ = engine.lua.getGlobal("order");
    defer engine.lua.pop(1);
    const order = try engine.lua.toString(-1);
    // The 64 keys join to 246 bytes; a longer string fails the slice's
    // bounds check in a test build.
    @memcpy(buf[0..order.len], order);
    return buf[0..order.len];
}

test "init: two engines hash strings with different seeds" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var e1 = try LuaEngine.init(testing.allocator, &ctx);
    defer e1.deinit();
    var e2 = try LuaEngine.init(testing.allocator, &ctx);
    defer e2.deinit();

    // The orders can match only if the two seeds are equal (2^-32) or 64
    // keys hashed with different seeds land in the same slots, which is
    // far less likely still.
    var b1: [512]u8 = undefined;
    var b2: [512]u8 = undefined;
    try testing.expect(!std.mem.eql(u8, try keyOrder(&e1, &b1), try keyOrder(&e2, &b2)));
}

test "LUA_RELEASE is major.minor.release of the linked Lua" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    var engine = try LuaEngine.init(testing.allocator, &ctx);
    defer engine.deinit();

    // `_VERSION` is "Lua <major>.<minor>"; `LUA_RELEASE` extends it with
    // ".<release>".
    _ = engine.lua.getGlobal("_VERSION");
    defer engine.lua.pop(1);
    const v = try engine.lua.toString(-1);
    try testing.expect(std.mem.startsWith(u8, v, "Lua "));
    const major_minor = v["Lua ".len..];
    try testing.expect(std.mem.startsWith(u8, LUA_RELEASE, major_minor));
    try testing.expectEqual(@as(u8, '.'), LUA_RELEASE[major_minor.len]);
    _ = try std.fmt.parseInt(u8, LUA_RELEASE[major_minor.len + 1 ..], 10);
}

test "init: an allocation failure in init returns OutOfMemory and leaks nothing" {
    var db = try state_store.StateStore.open(testing.allocator, ":memory:");
    defer db.close();
    var ctx = testCtx(&db);
    // Index 0 is the allocator copy Lua gets as its userdata; index 1 is the
    // first block lua_newstate() asks for. A failure after it, in openBase()
    // and on, raises with no panic handler set and aborts, so the loop stops
    // here; the test below covers the rest of lua_newstate().
    for ([_]usize{ 0, 1 }) |i| {
        var failing: std.testing.FailingAllocator = .init(testing.allocator, .{ .fail_index = i });
        try testing.expectError(error.OutOfMemory, LuaEngine.init(failing.allocator(), &ctx));
    }
}

test "luaAlloc: lua_newstate frees a partly built state when any block fails" {
    // Fail the first block, then the second, and so on, until lua_newstate()
    // gets every block it asks for. After each failure lua_newstate() must
    // return null, having given back every block it took.
    var i: usize = 0;
    while (true) : (i += 1) {
        var failing: std.testing.FailingAllocator = .init(testing.allocator, .{ .fail_index = i });
        const ud = try testing.allocator.create(std.mem.Allocator);
        defer testing.allocator.destroy(ud);
        ud.* = failing.allocator();
        const state = ziglua.c.lua_newstate(luaAlloc, ud, 0) orelse continue;
        ziglua.c.lua_close(state);
        try testing.expect(i > 1);
        break;
    }
}
