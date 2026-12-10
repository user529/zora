# Zora — Writing Rules

This document is for the author of a rules file: the handlers zora calls, the
`bot.*` API, what a reload does to the file, and what delivery guarantees a
handler can rely on. Running the server, configuration and deployment are in
[MANUAL.md](MANUAL.md).

The rules API described here is version 1; rules read it as
`bot.rules_api_version`. Before installing a file, check it with `zora-check`
(see [Checking a Rules File](MANUAL.md#checking-a-rules-file)).

---

## Contents

1. [Writing Rules](#writing-rules)
2. [Async Rules (RULES_API v1)](#async-rules-rules_api-v1)
3. [Reloads and Your Rules](#reloads-and-your-rules)
4. [State and Delivery](#state-and-delivery)

---

## Writing Rules

Create (or edit) the file pointed to by `RULES_FILE`. It must define a global
function `on_message`. A file without one does not load. Neither does a file
that assigns a handler name something other than a function, or that defines
a function whose name is a near miss of a handler name, such as `on_mesage`
or `on_shedule`; [Hot-Reload](MANUAL.md#hot-reload) in the manual lists the
messages a worker logs for each.

### Function signature

```lua
---@param update table  Decoded Telegram Update object
---@return table        Usually {}; outgoing calls are emitted with tg.*
function on_message(update)
    -- ...
    tg.sendMessage{ chat_id = 123456789, text = "Hello" }
    return {}
end
```

`update` mirrors the [Telegram Update object](https://core.telegram.org/bots/api#update)
decoded directly from JSON into a Lua table. Fields not present in the
incoming JSON are `nil`.

### Scheduler handler

The `on_schedule` handler is optional. If defined, it fires when a scheduled
task's delay expires:

```lua
---@param payload table  The payload object passed to bot.schedule_at or bot.schedule_after
---@param id      integer The schedule row id (for dedup/cancellation via bot.unschedule)
---@return table         Usually {}; outgoing calls are emitted with tg.*
function on_schedule(payload, id)
    -- ...
    return {}
end
```

**At-least-once delivery:** If the process crashes between firing this handler
and completing the task, the same `id` may fire again after the process
restarts. Keep all side effects idempotent — for example, use a unique key
(like `message_id` from Telegram) instead of a counter. Any external service
the handler contacts must also handle duplicate requests gracefully.

### Outgoing calls

A handler sends Telegram API calls by emitting them. `tg.<method>{params}`
emits one call and is shorthand for
`bot.emit{ method = "<method>", params = {params} }`. Any Bot API method works;
zora checks each call against the vendored schema as `API_VALIDATION` sets.

```lua
-- Send a plain text message
tg.sendMessage{ chat_id = 123456789, text = "Hello!" }

-- Send a message with parse mode
tg.sendMessage{ chat_id = 123456789, text = "<b>Bold</b>", parse_mode = "HTML" }

-- Answer an inline keyboard callback query
tg.answerCallbackQuery{ callback_query_id = update.callback_query.id, text = "Done" }

-- Delete a message
tg.deleteMessage{ chat_id = 123456789, message_id = 42 }

-- The first call again, through bot.emit
bot.emit{ method = "sendMessage", params = { chat_id = 123456789, text = "Hello!" } }
```

A handler may also return an array of call tables, each shaped
`{ method = "...", params = {...} }`. Zora sends the emitted calls first, in
emit order, then the returned ones.

Zora sends the calls after the handler finishes. A yield (see
[Async Rules](#async-rules-rules_api-v1)) does not send them early. If the
handler raises an error or is reaped at its deadline, zora sends none of its
calls.

### File uploads

A parameter whose value is a file table turns the call into a multipart upload:

```lua
-- Read the file from disk
tg.sendPhoto{ chat_id = chat_id, photo = { __file = "/srv/zora/cat.jpg" } }

-- Send bytes held in Lua; `filename` is required
tg.sendDocument{ chat_id = chat_id,
                 document = { __file_bytes = csv, filename = "report.csv" } }
```

A file may be up to 50 MB, the Telegram limit for bot uploads. Zora logs and
drops a call with a larger file, an unreadable `__file` path, or a
`__file_bytes` table without `filename`.

### `bot.*` API

These functions are available inside `on_message` and `on_schedule`:

```lua
-- Per-user state (persisted in SQLite, keyed by Telegram user_id)
local state = bot.get_user_state(user_id)   -- returns table (empty on first call)
bot.set_user_state(user_id, state)          -- persists the table

-- Per-chat state (keyed by Telegram chat_id)
local state = bot.get_chat_state(chat_id)
bot.set_chat_state(chat_id, state)

-- Global key-value store (string → string)
local val = bot.get_global("key")           -- returns string or nil
bot.set_global("key", "value")

-- Logging (level: "info" | "warn" | "error")
bot.log("info", "processing user " .. user_id)

-- Fire-and-forget outgoing call (collected ahead of the return list)
bot.emit{ method = "sendMessage", params = { chat_id = ..., text = "..." } }
-- Shorthand: tg.<method>{params} ≡ bot.emit{ method="<method>", params=params }
tg.sendMessage{ chat_id = ..., text = "..." }

-- Scheduler: schedule a task to fire at a specific Unix timestamp (milliseconds)
-- Returns the schedule row id (an integer)
local id = bot.schedule_at{ at_ms = 1234567890123, payload = { ... } }

-- Scheduler: schedule a task to fire after N seconds from now (N >= 0;
-- a negative or non-finite N raises a Lua error)
-- Returns the schedule row id
local id = bot.schedule_after{ seconds = 60, payload = { ... } }

-- Scheduler: get the current time in milliseconds since Unix epoch
local now_ms = bot.now_ms()

-- Scheduler: cancel a scheduled task by row id (returns true if cancelled, false if not found)
local ok = bot.unschedule(id)
```

**API version guard** (optional):
```lua
assert(bot.rules_api_version == 1,
       "rules.lua requires rules_api_version 1, got " .. tostring(bot.rules_api_version))
```

### Available stdlib

The following Lua standard libraries are available: `base`, `math`, `string`,
`table`, `utf8`.

The following are **disabled** for security: `io`, `os`, `package`, `debug`,
`coroutine`, `require`, `dofile`, `loadfile`.

### Declaring globals

A rules file may declare its globals with Lua 5.5 `global` declarations.
Declarations are optional: a file without them works as before. A file with
at least one declaration must declare every global it uses, and `zora-check`
reports any other name as an error. Two forms behave differently.

`global<const> *` declares every name read-only:

```lua
global<const> *                      -- every name, read-only
global on_message                    -- except the handler
function on_message(update)
  return {}
end
```

Under `*`, a file with a misspelled name such as `prnt` still loads, and the
line fails only when it runs. A handler without its own `global` line fails to load:
`attempt to assign to const variable 'on_message'`.

An explicit list declares only the names it gives:

```lua
global bot, tg, json, string, on_message
function on_message(update)
  return {}
end
```

Every other free name is a load error, so a typo fails in `zora-check`
(`variable 'prnt' not declared`) instead of at run time. The list must name
every global the file reads, the library tables such as `string` and `math`
included.

In both forms, declare a handler with `global on_message` and define it with
a plain `function`. A handler written as `global function on_message` loads
at startup but fails every reload with
`global 'on_message' already defined`, because the rules it replaces
defined it. The worker then keeps the old rules.

### Execution limits

A handler may run at most 10 million Lua instructions between two yields; deep
recursion overflows the Lua stack. Either stops runaway loops and recursion. The
handler then fails like any Lua error: the worker logs a warning, sends none of
the handler's calls, rolls back the state writes of the running part, and
continues with the next update.

Zora limits state values to **64 KB** serialised and **8 levels** of table
nesting. A write that exceeds a limit raises a Lua error, and the stored value
stays as it was.

### Example rules file

```lua
function on_message(update)
    local msg = update.message
    if not msg or not msg.from then return {} end

    local user_id = msg.from.id
    local chat_id = msg.chat.id
    local text    = msg.text or ""

    local state = bot.get_user_state(user_id)
    state.count = (state.count or 0) + 1

    local total = tonumber(bot.get_global("total") or "0") + 1
    bot.set_global("total", tostring(total))

    if text == "/start" then
        state.step = "started"
        tg.sendMessage{ chat_id = chat_id,
                        text = "Welcome! You are message #" .. total }

    elseif text == "/stats" then
        tg.sendMessage{ chat_id = chat_id,
                        text = string.format("Your messages: %d | Total: %d",
                                  state.count, total) }

    else
        tg.sendMessage{ chat_id = chat_id, text = "Echo: " .. text }
    end

    bot.set_user_state(user_id, state)
    return {}
end
```

> **A fuller, annotated example** ships at `rules/rules-demo.lua`. It exercises
> the full rule API in one self-contained file — a command-dispatch router with `/start`,
> `/help`, `/stats`, `/menu` (inline keyboard), inline-button callbacks
> (`answerCallbackQuery` + `editMessageText`), and an async `/ping` that uses a
> tracked `bot.send_message` and then edits the message. It uses the `tg.*`
> shorthand throughout and documents `http_request`, `exec`, `shell`, and file
> upload in comments. It contacts no external service, so it is safe to point
> `RULES_FILE` at while exploring.

---

## Async Rules (RULES_API v1)

Lua rules can perform blocking I/O without blocking any worker thread. When a
rule calls a yielding function, the worker parks the coroutine and immediately
picks up the next update. The coroutine resumes when the I/O completes.

### Yielding functions (park the coroutine, return when I/O completes)

```lua
-- HTTP request; returns { status: integer, body: string, headers: table }
-- `headers` in the request is an optional map of name → value (both strings).
-- A transport error returns status = 0 with an empty headers table, so the
-- result is always safe to index.
local resp = bot.http_request{
    method  = "GET",
    url     = "https://example.com/api",
    headers = { Authorization = "Bearer " .. token, Accept = "application/json" },
    body    = "",
}
-- The response headers table keeps each name in the server's original casing.
-- Indexing is case-insensitive, so all three reads return the same value:
local ctype = resp.headers["content-type"]   -- or ["Content-Type"], ["CONTENT-TYPE"]
-- pairs() iterates the original casing.
for name, value in pairs(resp.headers) do bot.log("info", name .. ": " .. value) end

-- Run a subprocess by argv (no shell — safe for untrusted input)
-- `domain` comes from the user, but `bot.exec` passes it as a single argv
-- element, so there is no shell to inject into.
local r = bot.exec{ argv = { "dig", "+short", domain } }
-- r.exit_code: integer, r.stdout: string

-- Run a shell command (use bot.shell_quote for untrusted parts)
local r = bot.shell{ command = "echo hello" }

-- Send a message and get back the message_id (tracked send). `opts` adds
-- further sendMessage parameters. A failed send raises a Lua error.
local mid = bot.send_message{ chat_id = chat_id, text = "🔍 searching…",
                              opts = { parse_mode = "HTML" } }
```

### Fire-and-forget (does not park the coroutine)

```lua
bot.emit{ method = "sendMessage", params = { chat_id = id, text = "hi" } }
```

### Helpers

```lua
json.decode(str)      -- returns table; raises Lua error if input > JSON_MAX_BYTES or invalid JSON
json.encode(table)    -- returns string; raises Lua error if output > JSON_MAX_BYTES

bot.url_encode(str)   -- RFC 3986 percent-encoding; returns string
bot.shell_quote(str)  -- safe quoting for sh -c command strings; returns string
```

### Resource limits

Two limits bound coroutines:

- `WORKER_MAX_INFLIGHT` — if this many coroutines are already parked, the
  worker stops accepting new updates until a slot frees.
- `WORKFLOW_DEADLINE_MS` — the worker reaps coroutines running longer than
  this, discarding the coroutine and its unsent calls and freeing the slot. Set
  it to the maximum acceptable round-trip time for the slowest I/O operation a
  rule might perform.

### State writes across a yield

Each part of a handler between yields commits as one transaction: the part
before the first yielding call, and each part after a resume. State written
before a yield is saved once the coroutine parks, and a later error does not
roll it back. A read-modify-write that spans a yield (read state, call out,
write state) is therefore not atomic. Change state within one part, or keep the
change idempotent. Zora never holds a transaction across a yield, because that
would block every other writer for the length of the network call.

---

## Reloads and Your Rules

Zora reloads the rules file when it changes, without a restart. The manual
describes how zora notices the change and what each worker logs (see
[Hot-Reload](MANUAL.md#hot-reload)). This section covers what a reload does to
the file's globals and how to write a file that reloads cleanly.

**How a reload applies the file.** The worker runs the new file in its
existing Lua state, but the file's global assignments go to a separate
table first. A global the file reads before it assigns it comes from the
running rules, so `seen = seen or {}` keeps the table the old rules built.
Only when the whole file has run and its handlers pass the checks in
[Writing Rules](#writing-rules) does the worker copy the file's globals into
the running rules, all at once. A coroutine parked on I/O when the reload
happens finishes on the rules it started with.

**Caveats:**

- A reload never deletes a global. A global the new file does not assign
  keeps its old value, and `x = nil` on the top level of the file does not
  remove an old `x`. A handler dropped from the file, such as `on_schedule`,
  stays live until the next restart.
- Writes that do not go through a plain global name take effect at once and
  are not undone when the load fails: `_G.x = …`, `rawset(_G, …)`,
  `load("…")()`, a call into a function of the old rules that sets globals,
  and any `bot.*` call on the top level of the file.
- Reads through `_G` while the file loads see the old globals, not what the
  file assigned above them: `_G.x`, `_G["cmd_" .. name]`,
  `rawget(_G, …)` and `pairs(_G)`. A dispatch table built this way gets nil
  at startup and the previous version's functions on a reload.
- At startup there are no previous rules. A file that fails to load at
  startup leaves the worker without an `on_message` until a file that loads
  takes its place; the log lines are in [Hot-Reload](MANUAL.md#hot-reload).

**Write rules that reload cleanly.** Assign every global by its plain name,
keep state that must survive a reload in one table guarded with `or`, and
build lookup tables from locals. Keep `_G`, `rawset`, `load` and `bot.*`
calls out of the file's top level. A file written this way either reloads
whole or leaves the running rules untouched.

```lua
-- Reloads cleanly.
config = { limit = 10 }
seen   = seen or {}                  -- survives a reload

local function cmd_start(msg) ... end
local function cmd_help(msg)  ... end
local commands = { ["/start"] = cmd_start, ["/help"] = cmd_help }

function on_message(update) ... end
```

```lua
-- Does not: each line below takes effect at once or reads stale globals.
_G.config = { limit = 10 }           -- kept even if the file fails later
rawset(_G, "seen", {})               -- same, and wipes the state each reload
for _, c in ipairs({ "start", "help" }) do
    commands[c] = _G["cmd_" .. c]    -- reads the previous version's cmd_*
end
load("x = 1")()                      -- writes _G directly
bot.set_global("booted", "1")        -- runs even if the file fails later
```

---

## State and Delivery

Zora stores state in SQLite and exposes it to Lua via `bot.*` functions.
Three namespaces exist:

| Namespace | Key type | Use case |
|---|---|---|
| user state | `user_id` (integer) | per-user conversation state, step tracking |
| chat state | `chat_id` (integer) | per-group or per-channel state |
| global state | arbitrary string | shared counters, feature flags |

User and chat state values are Lua tables that zora stores as JSON; a read for
an unknown id returns an empty table `{}`, never `nil`. Global state maps a
string key to a string value; a read for an unknown key returns `nil`.

### Concurrency

Each worker thread holds its own SQLite connection in WAL mode. WAL lets reads
run concurrently, and SQLite serialises writes internally.

The `hash(user_id) % worker_count` routing steers a user's updates to one
worker in the common case, but this affinity is best-effort, not a guarantee.
Under queue saturation an update overflows to another worker — a different
SQLite connection — and within one worker a coroutine that yields on I/O lets
the next update for the same user run before it resumes. Two updates for one
user can therefore interleave. Write rules that tolerate this: prefer
idempotent updates keyed on something stable (such as `message_id`), and treat
ordering as a hint, not a guarantee.
