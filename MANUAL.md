# Zora — User Manual

Zora is a Telegram bot server that processes incoming updates using rules
written in Lua 5.5. It hot-reloads rules without restarting the process.

Zora is in beta. The features in this manual work as described. Some
interfaces may still change; the `schema` and `rules_api` version numbers in
the startup log mark the current contracts. [CHANGELOG.md](CHANGELOG.md)
lists what each release changes and what to check before you upgrade.

---

## Contents

1. [Prerequisites](#prerequisites)
2. [Build](#build)
3. [Configuration](#configuration)
4. [Registering the Webhook](#registering-the-webhook)
5. [Running](#running)
6. [Writing Rules](#writing-rules)
7. [Hot-Reload](#hot-reload)
8. [Checking a Rules File](#checking-a-rules-file)
9. [Database](#database)
10. [Encrypting State at Rest](#encrypting-state-at-rest)
11. [Migrating an Existing Database to v2](#migrating-an-existing-database-to-v2)
12. [Metrics](#metrics)
13. [Deployment Notes](#deployment-notes)

---

## Prerequisites

| Requirement | Version |
|---|---|
| Zig | 0.17.0 |
| Linux | x86_64, kernel ≥ 5.10 (inotify) |
| FreeBSD | x86_64, 15.0+ (inotify) |

FreeBSD added inotify(2) in 15.0, and zora uses it on both systems. A binary
built for FreeBSD 15 does not start on FreeBSD 14: the dynamic linker cannot
find the `inotify_*` symbols.

No other runtime dependencies. The build compiles SQLite and Lua 5.5 into
the binary.

The first build needs network access. It fetches the `ziglua` package from
`github.com`, the Lua 5.5 source from `www.lua.org`, and the `translate-c`
package, with its `aro` dependency, from `codeberg.org`. Zig stores them in
its package cache, and later builds run offline.

> **Note — jemalloc (optional, recommended).** Zora runs on the system
> allocator with no extra package. On Linux with glibc, the allocator can hold
> a large resident set under sustained load. Preloading jemalloc keeps the RSS
> flat. The `zora-run.sh` wrapper finds and preloads jemalloc through
> `LD_PRELOAD` when the library is present, so the only step is to install it
> (for example `apt install libjemalloc2`). If you set `LD_PRELOAD` yourself,
> the wrapper leaves it alone. See [Deployment Notes](#memory-and-the-zora-runsh-wrapper)
> for details.

---

## Build

```bash
# Debug build (with safety checks)
zig build

# Production build
zig build -Doptimize=fast

# Cross-compile for FreeBSD 15 from Linux
zig build -Dtarget=x86_64-freebsd.15.0 -Doptimize=fast

# Run unit tests
zig build test
```

The build produces `zig-out/bin/zora` and two tools next to it:
`zora-migrate` (see [Migrating an Existing Database to
v2](#migrating-an-existing-database-to-v2)) and `zora-check` (see [Checking
a Rules File](#checking-a-rules-file)).

The FreeBSD target needs the `.15.0` suffix. Plain `x86_64-freebsd` means
FreeBSD 14.0, which has no inotify, and the build stops with an error that
names the target to use.

### CPU target

By default the build targets the build host's own CPU (`native`), so the binary
may use instructions the run host lacks and fault with "invalid opcode" (SIGILL).
A larger or newer run host is not a safe bet — CPU vendors differ in which
instructions they support. When you build on one machine and run on another, pin
the CPU with `-Dcpu`:

```bash
# Build for a specific microarchitecture (here, AMD Zen 4)
zig build -Doptimize=fast -Dcpu=znver4

# Or build for a portable baseline that runs on any modern x86_64 host
zig build -Doptimize=fast -Dcpu=x86_64_v3
```

---

## Configuration

Zora reads all configuration from environment variables. This release has no
config file parser — use a shell wrapper, systemd `EnvironmentFile=`, or any
secret manager that exports env vars.

This manual groups the variables by subsystem in the order an update flows
through the process: `[bot]`, `[server]`, `[worker]`, `[io]`, `[dispatcher]`,
`[metrics]`.

### `[bot]` — token, rules, and storage

| Variable | Default | Required | Description |
|---|---|---|---|
| `BOT_TOKEN` | — | **yes** | Telegram Bot API token from @BotFather |
| `WEBHOOK_SECRET` | — | **yes** | Arbitrary secret string; Telegram sends it in `X-Telegram-Bot-Api-Secret-Token` on every update |
| `BOT_API_BASE` | `https://api.telegram.org` | no | Override the Telegram API base URL (useful for testing with a local mock) |
| `RULES_FILE` | `rules/rules.lua` | no | Path to the Lua rules file |
| `DB_PATH` | `state.db` | no | Path to the SQLite database file |
| `STATE_ENCRYPTION_KEY` | — | no | Passphrase for [state-at-rest encryption](#encrypting-state-at-rest). When set to a non-empty value, zora encrypts every stored payload; when unset or empty, the database stays plaintext |
| `SCHEMA_FILE` | `schema/botapi.json` | no | Path to the vendored Telegram Bot API schema used for outgoing-call validation |
| `API_VALIDATION` | `warn` | no | Outgoing-call validation mode: `off` (disabled), `warn` (log but send), `strict` (drop invalid calls) |
| `METRICS_LOG` | `false` | no | **Deprecated.** Set to `true` to emit a counter snapshot to the log every 60 seconds. The snapshot is frozen at an older counter set. Scrape [`METRICS_ADDR`](#metrics) instead |

**`BOT_TOKEN` and `WEBHOOK_SECRET` are mandatory.** The process exits with a
clear error message if either is absent.

### `[server]` — inbound webhook

| Variable | Default | Description |
|---|---|---|
| `LISTEN_ADDR` | `0.0.0.0:8443` | `host:port` the HTTP server binds to |
| `WEBHOOK_POOL_THREADS` | `cpu_count` | Number of inbound webhook connection-handler threads. The default is at least 2; the server runs at least one. One accept thread hands accepted connections to this pool |

### `[worker]` — Lua workers

| Variable | Default | Description |
|---|---|---|
| `WORKER_THREADS` | `cpu_count` | Number of Lua worker threads (minimum 2) |
| `WORKER_QUEUE_CAPACITY` | `1024` | Bounded queue depth per worker. When a worker's queue is full, the server places the update on another worker's queue; when every queue is full, it answers `503` and Telegram redelivers the update later |
| `WORKER_MAX_INFLIGHT` | `64` | Maximum coroutines parked simultaneously per worker thread |
| `WORKFLOW_DEADLINE_MS` | `60000` | Maximum wall-clock lifetime of a single coroutine workflow in milliseconds |
| `JSON_MAX_BYTES` | `1048576` | Maximum size in bytes of `json.decode` input and `json.encode` output; a larger value raises a Lua error |

### `[io]` — blocking I/O pool

| Variable | Default | Description |
|---|---|---|
| `IO_POOL_THREADS` | `8` | Number of blocking I/O pool threads (HTTP, exec, shell) |
| `IO_QUEUE_CAPACITY` | `256` | I/O job queue depth shared across all pool threads |
| `IO_JOB_TIMEOUT_MS` | `30000` | Per-job wall-clock timeout in milliseconds. The pool kills a child process that exceeds it and cuts off an HTTP response that has not arrived by then. The connect and TLS handshake are bounded by the kernel connect timeout instead |
| `PROC_MAX_OUTPUT_BYTES` | `65536` | Maximum bytes of stdout captured from child processes; zora truncates the excess |

### `[dispatcher]` — outbound Telegram calls

| Variable | Default | Description |
|---|---|---|
| `DISPATCHER_THREADS` | `2 * cpu_count` | Outbound HTTP threads sending to the Telegram API. The default is at least 2; an explicit value must be at least 1. Each sends sequentially, so this multiplies outbound throughput; raise it for high send rates (e.g. premium) |
| `DELAY_QUEUE_CAPACITY` | `4096` | Capacity of the retry-after delay queue. Calls held back by a Telegram rate limit (HTTP 429) wait here; an overflow drops the call with a warning |
| `RETRY_AFTER_MAX_MS` | `60000` | Upper bound, in milliseconds, on how long a 429-throttled call waits before retry. Zora caps longer `retry_after` values from Telegram to this |
| `RETRY_AFTER_DEFAULT_MS` | `1000` | Retry-after wait, in milliseconds, used when a Telegram 429 response omits the duration |

### `[metrics]` — Prometheus scrape endpoint

| Variable | Default | Description |
|---|---|---|
| `METRICS_ADDR` | — | `host:port` for the Prometheus scrape endpoint. Unset disables the endpoint. The port carries no authentication, so bind it to `127.0.0.1` or firewall it. See [Metrics](#metrics) |

### Example

```bash
export BOT_TOKEN="123456:ABCDEFghijklmnopqrstuvwxyz"
export WEBHOOK_SECRET="my-random-secret-string"
export LISTEN_ADDR="0.0.0.0:8443"
export RULES_FILE="/etc/zora/rules.lua"
export DB_PATH="/var/lib/zora/state.db"
export METRICS_ADDR="127.0.0.1:9100"
./zora-run.sh
```

---

## Registering the Webhook

Telegram delivers updates by POSTing to an HTTPS URL you provide. Zora
handles plain HTTP internally; use nginx or Caddy for TLS termination in
front of it.

```bash
BOT_TOKEN="123456:ABCDEFghijklmnopqrstuvwxyz"
WEBHOOK_URL="https://yourdomain.com/webhook"
WEBHOOK_SECRET="my-random-secret-string"

curl -X POST "https://api.telegram.org/bot${BOT_TOKEN}/setWebhook" \
     -H "Content-Type: application/json" \
     -d "{
       \"url\": \"${WEBHOOK_URL}\",
       \"secret_token\": \"${WEBHOOK_SECRET}\",
       \"allowed_updates\": [\"message\", \"callback_query\"]
     }"
```

Verify the webhook is active:

```bash
curl "https://api.telegram.org/bot${BOT_TOKEN}/getWebhookInfo"
```

### Minimal nginx config (TLS termination)

```nginx
server {
    listen 443 ssl;
    server_name yourdomain.com;

    ssl_certificate     /etc/letsencrypt/live/yourdomain.com/fullchain.pem;
    ssl_certificate_key /etc/letsencrypt/live/yourdomain.com/privkey.pem;

    location /webhook {
        proxy_pass http://127.0.0.1:8443;
        proxy_set_header Host $host;
    }
}
```

---

## Running

```bash
# Foreground (logs to stderr)
BOT_TOKEN="..." WEBHOOK_SECRET="..." ./zora-run.sh

# Background with nohup
BOT_TOKEN="..." WEBHOOK_SECRET="..." nohup ./zora-run.sh &

# Graceful shutdown
kill -TERM $PID
```

On `SIGTERM` or `SIGINT`, zora drains in-flight work and exits with status 0.
The steps run in this order:

1. The webhook server stops accepting connections.
2. Each worker stops taking new updates and finishes its parked handlers. A
   handler waiting on `bot.http_request`, `bot.exec` or `bot.shell` resumes
   when its I/O completes or reaches `IO_JOB_TIMEOUT_MS`.
   `WORKFLOW_DEADLINE_MS` still reaps a handler that runs too long.
3. The dispatchers send every call left in their queue, including the calls
   the handlers emitted in step 2, and then exit.

Shutdown does not deliver everything:

- An update that the server accepted but no worker started is dropped. The
  server has already answered `200`, so Telegram does not send it again.
- A call held after a `429` is sent only if its `Retry-After` window ends
  before the dispatchers exit. Otherwise zora drops it.
- zora sets no overall time limit on shutdown. Each send attempt times out
  after 30 s and is retried once, so with many queued calls and an
  unreachable API the drain can outlast the service manager's stop timeout
  (systemd `TimeoutStopSec`, 90 s by default). The service manager then
  kills the process, and the calls still queued are lost.

### Startup log

```
info(main): zora starting (branch=dev release=2 schema=2 rules_api=1 lua=5.5.1 api_validation=warn enc=off rules_hash=sha256:4f1c2a9e7b0d)
```

The banner prints eight identifiers:

| Field | Meaning |
|---|---|
| `branch` | Git branch at build time |
| `release` | Monotonic build counter |
| `schema` | SQLite schema contract version |
| `rules_api` | Lua `bot.*` API contract version |
| `lua` | Lua release built into the binary (`major.minor.release`) |
| `api_validation` | Active outgoing-call validation mode (`off`, `warn`, or `strict`) |
| `enc` | Whether state-at-rest encryption is on (`on`) or off (`off`) |
| `rules_hash` | First 12 hex characters of the SHA-256 of the rules file read at startup, the prefix `sha256sum` prints; `none` when the file could not be read |

### Effective configuration dump

After the banner, zora prints every effective setting, one line per variable,
under the `config` scope. It groups the lines by subsystem — `[bot]`,
`[server]`, `[worker]`, `[io]`, `[dispatcher]`, `[metrics]` — in the order an
update flows through the process. Each value is the one in force after zora
applies its defaults, so the dump is the quickest way to confirm what the
process loaded.

```
info(config): [bot] BOT_TOKEN=123****wxYZ
info(config): [bot] WEBHOOK_SECRET=sup****alue
info(config): [bot] BOT_API_BASE=https://api.telegram.org
info(config): [server] LISTEN_ADDR=0.0.0.0:8443
info(config): [worker] WORKER_THREADS=8
info(config): [io] IO_POOL_THREADS=8
info(config): [dispatcher] DISPATCHER_THREADS=16
info(config): [metrics] METRICS_ADDR=disabled
```

Zora masks `BOT_TOKEN`, `WEBHOOK_SECRET`, and `STATE_ENCRYPTION_KEY`: it prints
a short prefix and suffix and replaces the rest with `****`. The mask hides a
value of three characters or fewer in full. It reveals at most the first three and last four
characters, never more than half the value, and never its length — so the dump
is safe to leave in a log. Zora prints every other value in full.

---

## Writing Rules

The rules file is a Lua 5.5 script that defines `on_message` and, when it uses
the scheduler, `on_schedule`. [RULES_API.md](RULES_API.md) covers writing it:
the handlers, the `bot.*` API, async I/O, reloads, state and delivery. Check a
file before installing it with `zora-check` (see
[Checking a Rules File](#checking-a-rules-file)).

---

## Hot-Reload

Zora watches the directory that holds `RULES_FILE` with inotify, on Linux and
on FreeBSD 15. It reacts only to events for the rules file's name, so an edit
in place, a rename into place, and a delete followed by a new file are all
seen. No polling, no restart required.

**How to update rules:**

```bash
# Atomic rename (recommended — avoids a window where the file is empty)
cp rules_new.lua rules.lua.tmp && mv rules.lua.tmp rules.lua

# Or edit in place with your editor — vim, nano, etc. all work
vim rules/rules.lua
```

**What happens on change:**

1. The watcher thread reads the file whole, computes its SHA-256 and
   publishes the bytes as a new version, a *snapshot*:
   `rules.lua changed: v1 sha256:4f1c2a9e7b0d -> v2 sha256:9a03e1d2c4b8 — workers will reload`
   at `INFO` level. The watcher does not parse or validate the file.
   - A file with the same bytes as the current snapshot publishes nothing:
     `rules.lua unchanged (v2 sha256:9a03e1d2c4b8) — no reload`. Saving a
     file without changes does not reload the rules.
   - A file larger than 1 MiB, or one the watcher cannot read, publishes
     nothing either. The watcher logs
     `rules file '<path>' is over 1 MiB — keeping v2 sha256:9a03e1d2c4b8` or
     `rules file '<path>': <error> — keeping …` at `WARN` level.

   The version counts snapshots since the process started: the file read at
   startup is v1. The hash names the content and does not depend on the
   process: `sha256sum rules.lua` prints the same first 12 characters.
2. Each worker compares the snapshot version to the last one it saw before
   it handles the next update. When the snapshot is ahead, the worker copies
   its bytes and reloads its own Lua state from the copy, not from the file
   on disk. All workers that load version N load the same bytes, even when
   the file has changed again since.
3. If the new file fails to load, the worker logs
   `worker N: reload failed v2 sha256:9a03e1d2c4b8 -> v3 sha256:c0ffee123456, keeping v2: <cause>`
   at `WARN` level and keeps the rules it already had: nothing the file
   assigned takes effect. The line names the version the worker runs, the
   version it tried, and the version it keeps. The cause is the Lua
   error message: the file, line and parser message for a syntax error, or
   the message and a stack traceback for an error raised while the file
   runs. A file that runs to the end still fails when its handlers are
   wrong, and the cause names the handler:
   - it defines no `on_message`: `rules.lua: rules define no on_message function`;
   - it defines a global function whose name differs from `on_message` or
     `on_schedule` but is at most two edits away (insert, delete, change or
     swap of adjacent letters; case ignored):
     `rules.lua: on_shedule looks like a misspelled on_schedule`;
   - it assigns a handler name something other than a function:
     `rules.lua: on_schedule is a number, not a function`.

   A cause longer than 1 KiB is cut and ends with `[truncated]`. Each worker
   logs its own line.
   The worker logs
   `worker N: reloaded rules v2 sha256:9a03e1d2c4b8 -> v4 sha256:7d41b0e9a2f3`
   at `INFO` only when the load succeeds. Its left side is the last version
   that loaded, so after failed versions it still names the rules the worker
   ran until then. A failed version still counts as seen, so a broken file
   is not retried until the file changes again.
4. If the rules file is deleted or renamed away, the workers keep their current
   rules and the watcher logs a warning. A new file under the same name counts
   as a change.

Each worker reloads on its own, so during a reload some workers may run the
new rules for a short window while others still run the old ones. The
version and hash in each worker's log line show which rules it runs.

How the worker applies a new file, and how to write a file that reloads
cleanly, is in [RULES_API.md](RULES_API.md#reloads-and-your-rules).

**Caveats:**

- At startup there are no previous rules. If the rules file fails to load
  for any of the reasons above, the worker logs
  `worker N: initial rules load failed v1 sha256:4f1c2a9e7b0d: <cause>` at
  `WARN` level and starts without an `on_message`; it then logs every
  update as `on_message not found` and produces no actions. A missing,
  unreadable or over-1 MiB file gives `rules_hash=none` in the banner and
  `worker N: initial rules load failed: no rules snapshot (the rules file could not be read)`;
  the first file that appears under the name loads as a reload. A file that
  raises part-way through does not leave the handlers defined above the
  error in place. There is no `.bak` fallback.
- `luac -p rules.lua` catches syntax errors only. It does not catch a
  missing or misspelled handler or an error raised while the file runs.
  `zora-check` catches all three before you install the file (see
  [Checking a Rules File](#checking-a-rules-file)).

---

## Checking a Rules File

`zora-check` loads a rules file the way a worker does and reports whether a
worker would accept it. It needs no server, database or Telegram, so a
deploy script or CI job can run it before the file reaches `RULES_FILE`.

```bash
zora-check rules_new.lua
```

It prints one line of JSON on stdout:

```
{"ok":true,"rules":"sha256:4f1c2a9e7b0d","handlers":{"on_message":true,"on_schedule":false},"rules_api":1,"lua":"5.5.1"}
{"ok":false,"rules":"sha256:9a03e1d2c4b8","error":"rules_new.lua:2: attempt to index a nil value (local 'cfg')\nstack traceback:\n\trules_new.lua:2: in main chunk","lua":"5.5.1"}
{"ok":false,"rules":null,"error":"rules_new.lua: FileNotFound","lua":"5.5.1"}
```

| Field | Meaning |
|---|---|
| `ok` | `true` when a worker would load the file |
| `rules` | First 12 hex characters of the file's SHA-256, in the notation of the banner's `rules_hash` and of the reload lines; `null` when the tool could not read the file whole |
| `handlers` | Which of `on_message` and `on_schedule` the file defines; present when `ok` is `true` |
| `rules_api` | `bot.rules_api_version` of this build; present when `ok` is `true` |
| `error` | Why the check failed: the load error as a worker logs it, or `<path>: <reason>` when the tool could not read the file or start Lua; present when `ok` is `false` |
| `lua` | Lua release built into this build, as the banner's `lua` prints it; present in every report |

The exit status is 0 when `ok` is `true` and 1 when it is `false`. A usage
error (no argument, more than one, or an argument that starts with `-`)
exits with 2, writes the usage line to stderr and leaves stdout empty. Pass
a file whose name starts with `-` as `./-name`.

**What it checks.** `zora-check` uses the Lua 5.5 built into zora, the same
sandbox and the same loader as a worker. A file passes when it compiles,
its top level runs to the end, and its handlers pass the checks of a reload
(see [Hot-Reload](#hot-reload)): `on_message` is a function, no handler name
holds anything else, and no function name is a near miss of a handler's.
The size limit is the same 1 MiB. `luac -p` checks only that the file
compiles, and the system `luac` may be another Lua version.

**What it leaves out.** `zora-check` opens no database and sends nothing.
Every `bot.*` function raises
`bot.<name>: not available in zora-check (called at load time)`;
`tg.<method>{}` goes through `bot.emit` and raises with that name.
`bot.rules_api_version`, `json.encode` and `json.decode` work as in a
worker. `print` writes to stderr, so stdout holds the report alone.

**Caveats:**

- The handlers do not run. An error inside `on_message` shows only when an
  update reaches it.
- A `bot.*` call on the top level of the file fails the check, although a
  worker would run it. Such calls do not belong on the top level (see
  [Reloads and Your Rules](RULES_API.md#reloads-and-your-rules)).
- A top-level loop that never ends hangs `zora-check`, as it hangs a worker
  that loads the file. Run the check under a time limit.
- It checks one file per run.

**Deploy with a check:**

```bash
timeout 10 zora-check rules_new.lua \
  && cp rules_new.lua rules.lua.tmp && mv rules.lua.tmp rules.lua
```

After the reload, each worker logs
`reloaded rules … -> vN sha256:4f1c2a9e7b0d`. Its hash equals the `rules`
field of the check, so the log shows that the file running is the file
checked.

The tool builds with the rest of zora; the binary is
`zig-out/bin/zora-check`. `zig build zora-check -- rules_new.lua` builds and
runs it in one step.

---

## Database

Zora creates the SQLite database automatically on first run. It checks the
schema version at startup; if the version does not match the compiled-in
`SCHEMA_VERSION`, zora exits with an explicit error rather than silently
migrating.

```
error(main): database 'state.db': SchemaMismatch
```

To inspect or back up the database at any time:

```bash
sqlite3 state.db ".dump"
sqlite3 state.db "SELECT * FROM user_state LIMIT 10;"
sqlite3 state.db "PRAGMA integrity_check;"
```

The current schema version is 2. A database created by an earlier zora (schema 1)
needs a one-time upgrade; this release does not open it as is. See [Migrating an
Existing Database to v2](#migrating-an-existing-database-to-v2). When encryption
is on, the payload columns hold ciphertext, so `.dump` and `SELECT` return BLOBs
rather than readable JSON; see [Encrypting State at Rest](#encrypting-state-at-rest).

---

## Encrypting State at Rest

By default zora stores state as plaintext JSON. Set `STATE_ENCRYPTION_KEY` to a
passphrase and zora encrypts every stored payload instead. The feature is off
unless the variable holds a non-empty value: `STATE_ENCRYPTION_KEY=` counts as
unset. Plaintext databases are unchanged.

### What it protects

Encryption guards the database file at rest — a copy, a backup, or a stolen disk
— against someone who does not hold the passphrase. It does not protect state
while a rule runs: zora decrypts a value to process it, so the value lives in
process memory, and inside Lua, in the clear. It is also not a defence against a
strong attacker with a large offline budget against a weak passphrase. Pick a
long, high-entropy passphrase and store it in the same secret manager you use for
`BOT_TOKEN`.

### What is and is not encrypted

Zora encrypts the payload of every state row: user state, chat state, global
values, and scheduler payloads. It does not encrypt the keys (user id, chat id,
global key, schedule id, and fire time) or the table structure, so row counts and
timing stay visible. Each encrypted value carries a fixed 40-byte envelope (a
24-byte nonce and a 16-byte tag); there is no other size change.

### How it works

- **Cipher.** XChaCha20-Poly1305, an authenticated cipher. Zora draws a fresh
  24-byte nonce from the system CSPRNG for every write, so two encryptions of the
  same value differ.
- **Key.** Argon2id derives a 32-byte key from the passphrase and a random
  16-byte salt. Zora stores the salt and the Argon2id cost parameters in the
  database, so a later parameter change does not lock out an existing database.
- **Verifier.** On first run zora encrypts a known constant and stores it. On a
  later open it checks the passphrase against that verifier and fails fast on a
  mismatch, before it reads or writes any user data.

### Key hygiene

Zora holds the derived key in a locked memory page (`mlock`, best-effort) so it
does not reach swap, and wipes the key on shutdown. It strips
`STATE_ENCRYPTION_KEY` — along with `BOT_TOKEN` and `WEBHOOK_SECRET` — from the
environment of any child process a rule spawns through `bot.shell` or
`bot.exec`. The configuration dump masks the passphrase like the other
secrets, and the startup banner shows only `enc=on` or `enc=off`, never the value.

### Enabling it

- **New database.** Set `STATE_ENCRYPTION_KEY` before the first run. Zora creates
  the database encrypted and records the salt, parameters, and verifier.
- **Existing plaintext database.** The running server does not encrypt in place.
  Convert the database with `zora-migrate` (see [Migrating an Existing Database to
  v2](#migrating-an-existing-database-to-v2)).

### Operational behaviour

- A wrong passphrase on startup exits with `WrongEncryptionKey`, before any read
  or write.
- A mode mismatch — the key is set but the database is plaintext, or the key is
  unset but the database is encrypted — exits with `EncryptionModeMismatch` and
  points to the migration tool.
- **The passphrase is not recoverable.** If you lose it, the encrypted data is
  gone; there is no backdoor.
- An encrypted database inspected with `sqlite3` shows ciphertext BLOBs in the
  payload columns, not readable JSON.

---

## Migrating an Existing Database to v2

The state-at-rest encryption feature raised the schema version from 1 to 2 and
changed how payloads are stored. The server refuses to open a v1 database and
exits with `SchemaMismatch`; the `zora-migrate` tool upgrades it. The source file
is never modified — the tool writes a new v2 file, which you swap in once you are
satisfied.

```bash
# Plaintext v1 -> plaintext v2
zora-migrate --in state.db --out state.v2.db

# Plaintext v1 -> encrypted v2 (the same variable the server uses)
STATE_ENCRYPTION_KEY=… zora-migrate --in state.db --out state.v2.db

mv state.v2.db state.db   # once you are satisfied
```

`STATE_ENCRYPTION_KEY` selects the output as it does for the server: set to a
non-empty value, the new database is encrypted (see
[Encrypting State at Rest](#encrypting-state-at-rest)); unset or empty, it is
plaintext v2. The tool copies every user, chat, global, and scheduler row —
preserving scheduler ids and pending leases — then reopens the result to confirm
it is valid before finishing. It refuses to overwrite an existing `--out` file and
refuses a source that is not schema v1. It hardens its own process — it locks
all its memory and suppresses core dumps — so the passphrase and the decrypted
data do not reach swap or a core file. (The server locks only the page that
holds the derived key.)

The tool builds with the rest of zora; the binary is `zig-out/bin/zora-migrate`.

---

## Metrics

Zora exposes runtime counters over a Prometheus scrape endpoint. Set
`METRICS_ADDR` to a `host:port` and zora serves the metrics there; leave it
unset and the endpoint does not start. The endpoint runs on its own thread. A
scrape reads the counters and takes each queue's lock once to sample its depth;
it does nothing else on the update path. Zora logs a failed scrape at `warn`
and drops it.

### The endpoint

```bash
export METRICS_ADDR="127.0.0.1:9100"
./zora-run.sh

# Scrape it:
curl http://127.0.0.1:9100/metrics
```

`GET /metrics` returns the counter set in the Prometheus text exposition
format (version 0.0.4). Every other path and method returns `404`.

The port carries **no authentication**. Anyone who reaches it reads the
counters. Bind it to `127.0.0.1`, or firewall the port so only the scraper
reaches it. A Prometheus scrape job needs only the target address:

```yaml
scrape_configs:
  - job_name: zora
    static_configs:
      - targets: ["127.0.0.1:9100"]
```

### Exposed metrics

Every metric name carries the `zora_` prefix. Counters only rise; gauges rise
and fall. Zora samples the queue depths at scrape time, so they cost nothing
between scrapes.

| Metric | Type | Meaning |
|---|---|---|
| `zora_updates_received_total` | counter | Webhook updates accepted and enqueued |
| `zora_updates_rejected_total{reason}` | counter | Webhook requests rejected before enqueue. `reason`: `forbidden`, `oversize`, `malformed` |
| `zora_updates_processed_total{outcome}` | counter | Handler runs completed. `outcome`: `ok`, `lua_error` |
| `zora_api_calls_total{outcome}` | counter | Outbound Telegram API calls. `outcome`: `ok`, `failed` |
| `zora_api_call_retries_total` | counter | Retry attempts after a failed API send |
| `zora_rules_reloads_total{outcome}` | counter | Hot reloads of the rules file. `outcome`: `ok`, `failed` |
| `zora_scheduler_jobs_fired_total` | counter | Scheduled jobs claimed and dispatched to workers |
| `zora_route_overflow_total` | counter | Updates placed on a non-primary worker because the primary queue was full |
| `zora_route_drop_total` | counter | Webhook connections the server dropped for lack of capacity: every worker queue full (`503`), the connection limit of 1024 reached (closed without a response), or no memory for the request body (`500`). The server counts connections, not updates: at accept time it has not read the request yet. Telegram sends a dropped update again later |
| `zora_throttle_429_total` | counter | HTTP 429 responses observed from the Telegram API |
| `zora_throttle_delayed_total` | counter | Calls parked in the delay queue by rate limiting |
| `zora_throttle_shed_total` | counter | Calls dropped on delay-queue overflow |
| `zora_throttle_delay_depth` | gauge | Calls currently parked in the delay queue |
| `zora_io_jobs_total` | counter | I/O jobs executed by the io_pool |
| `zora_io_errors_total` | counter | I/O jobs that ended in an error |
| `zora_io_timeouts_total` | counter | I/O jobs killed at `IO_JOB_TIMEOUT_MS` |
| `zora_io_jobs_inflight` | gauge | I/O jobs currently executing |
| `zora_coroutines_inflight` | gauge | Lua coroutines parked on I/O across all workers |
| `zora_coroutines_reaped_total` | counter | Coroutines dropped at `WORKFLOW_DEADLINE_MS` |
| `zora_tracked_send_failures_total` | counter | Tracked sends that failed or lacked a `message_id` |
| `zora_dispatch_timeouts_total` | counter | Sends abandoned at the dispatcher's per-attempt poll-gate deadline (30 s); a rising rate means a middlebox is dropping idle keep-alive connections |
| `zora_response_oversize_total` | counter | API replies dropped for exceeding the response ceiling |
| `zora_worker_queue_depth{worker}` | gauge | Updates waiting in each worker queue, one series per worker |
| `zora_dispatcher_queue_depth` | gauge | API calls waiting in the dispatcher queue |
| `zora_build_info{release,branch}` | gauge | Build identity; the value is always `1` |

A ready-made Grafana dashboard covering every metric above ships at
`docs/grafana/zora-dashboard.json` (Grafana 11.x). Import it and pick your
Prometheus datasource when prompted. `docs/grafana/check-dashboard.sh` checks
the dashboard still covers every metric this build exposes.

`route_overflow` records where the `hash(user_id) % worker_count` affinity
relaxes under load — see [State and Delivery](RULES_API.md#concurrency). `route_drop`
records load the server could not take at all; a rate above zero means zora
does not keep up with the webhook traffic.

### The deprecated `METRICS_LOG` snapshot

`METRICS_LOG` predates the scrape endpoint and is off by default. When set to
`true`, zora writes a one-line counter snapshot to the log every 60 seconds and
logs a deprecation warning at startup. The snapshot is frozen at an older,
smaller counter set and does not grow with new metrics. Prefer the scrape
endpoint; `METRICS_LOG` stays only for setups without a Prometheus scraper.

---

## Deployment Notes

- **TLS**: Zora speaks plain HTTP. Put nginx or Caddy in front for TLS
  termination. Telegram requires HTTPS for webhooks.
- **Firewall**: Bind `LISTEN_ADDR` to `127.0.0.1` and expose only the
  reverse-proxy port publicly.
- **Systemd**: Use `EnvironmentFile=/etc/zora/env` to supply secrets;
  set `Restart=on-failure`. For `ExecStart`, prefer the `zora-run.sh`
  wrapper over the bare binary (see below).
- **Database backups**: `state.db` is a standard SQLite WAL file. Copy it
  with `sqlite3 state.db ".backup backup.db"` while the bot is running. When
  encryption is on, the backup is ciphertext too, so it carries the same
  protection as the live file.
- **Metrics**: Set `METRICS_ADDR` to expose a Prometheus scrape endpoint;
  bind it to `127.0.0.1` or firewall the port, since it carries no auth. See
  [Metrics](#metrics). The older `METRICS_LOG` snapshot line is deprecated.
- **Multiple instances**: Not supported in this beta. A single instance
  handles all traffic.
- **CPU target**: A binary built with the default `native` target may use
  instructions the run host lacks and crash with SIGILL. When the build host and
  run host have different CPUs, pin `-Dcpu` (see [Build](#build)).

### Memory and the `zora-run.sh` wrapper

On Linux with glibc, the standard allocator can keep a large resident set
under sustained load. Preloading jemalloc keeps the RSS flat. The `zora-run.sh`
wrapper handles this with no rebuild:

1. If you set `LD_PRELOAD` yourself, the wrapper uses it and does not search.
2. On FreeBSD it does nothing — jemalloc is already the system `libc` malloc.
3. On Linux it finds jemalloc and preloads it through `LD_PRELOAD`.
4. If jemalloc is absent, it caps glibc arenas (`MALLOC_ARENA_MAX=2`); on musl
   it leaves the standard allocator in place.

Install jemalloc to get step 3 (for example `apt install libjemalloc2`); the
wrapper preloads it automatically on the next start.

The wrapper is POSIX `sh` and `exec`s the binary, so signals and `$MAINPID`
pass straight through. It works the same as a systemd `ExecStart`, an
rc.d / runit / dinit run script, or a container ENTRYPOINT.

```bash
# Bare binary — system allocator
BOT_TOKEN="..." WEBHOOK_SECRET="..." ./zig-out/bin/zora

# Through the wrapper — jemalloc preloaded when present
BOT_TOKEN="..." WEBHOOK_SECRET="..." ./zora-run.sh
```
