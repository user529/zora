# Changelog

This file lists what each zora release changes, newest release first. The
number in `RELEASE` names a release, and the startup banner prints it as
`release=`. When a release can break something that works today, its
section opens with an Upgrading block: read it before you replace the
binary.

## 11 (2026-12-10)

### Upgrading

Rules now run on Lua 5.5.1 instead of Lua 5.4. `RULES_API_VERSION` stays 1:
the `bot.*` and `tg.*` functions do not change, but the language under them
does. Most rules files load and behave as before. These changes can break a
file or change the text it sends:

| Change in Lua 5.5 | What a rules file sees |
|---|---|
| A `for` loop variable is read-only | `for i=1,n do i = i + 1 end` no longer loads: `attempt to assign to const variable 'i'` |
| A float prints with enough digits to read it back | `tostring(0.1+0.2)` was `0.3`, now `0.30000000000000004`; `tostring(1/3)` was `0.33333333333333`, now `0.33333333333333331`; `tostring(2^53)` was `9.007199254741e+15`, now `9007199254740992.0`. Integers print as before |
| `error(nil)` raises a string | `select(2, pcall(error))` was `nil`, now `<no error object>` |
| `collectgarbage` options changed | `collectgarbage("incremental")` and `collectgarbage("generational")` ignore numeric arguments; set the collector with the new `collectgarbage("param", name, value)`. `"setpause"` and `"setstepmul"` are gone: the call raises `invalid option` |
| The length of a table with holes | `#t` on a table with `nil` inside its array part was never defined by the language, and Lua 5.5 counts differently: `#{1,nil,3}` was 3, now 1; `#{nil,nil,3}` was 3, now 0 |
| `global` is a new keyword in Lua 5.5 | zora builds Lua with `global` not reserved: `local global = 1` still loads |

zora formats the numbers in user and chat state and in the JSON of
outgoing calls itself, so those do not change. Any other float that Lua
turns into text does: through `..`, `tostring`, `table.concat` or
`string.format("%s", …)`, and where a `bot.*` function takes a string, such
as the value of `bot.set_global` or the message of `bot.log`. `%d`, `%f`
and `%g` print as before.

The order in which `pairs` visits string keys was not stable under Lua 5.4
and is not under 5.5: each Lua state takes a random seed for its string
hashes, so the order differs between workers and between runs.

Upgrade in this order:

1. Run every rules file through `zora-check` of the new binary, before you
   stop the server. The report must say `"ok":true` and `"lua":"5.5.1"`. At
   startup a server has no previous rules to fall back on: a file that does
   not load leaves every worker without `on_message`, and no update gets an
   answer (see [Hot-Reload](MANUAL.md#hot-reload), Caveats).
2. Fix the files the check rejects, and search the rest for the cases in
   the table above that only change text.
3. Replace the binary and start the server. The banner shows `lua=5.5.1`,
   and no worker logs `initial rules load failed`.

To roll back, first check every rules file with the previous release's
`zora-check`: a file that uses the new `global` declarations does not load
on Lua 5.4, and the same startup failure follows. Then start the previous
binary on the same database. The database schema and the state format are
the same in 511 and 512.

### Changed

- Rules run on Lua 5.5.1, up from Lua 5.4.

### Added

- The startup banner prints the Lua release after `rules_api`
  (`rules_api=1 lua=5.5.1`), and every `zora-check` report ends with it
  (`"lua":"5.5.1"`), whatever the outcome.
- Rules files can declare their globals, a Lua 5.5 feature. With an
  explicit list of globals, `zora-check` reports a misspelled name as a load
  error. [Declaring globals](RULES_API.md#declaring-globals) shows the two
  forms, and how to declare a handler so that the file still reloads.

The git history holds the changes of earlier releases.
