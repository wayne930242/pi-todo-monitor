# Changelog

## Unreleased

- Opening a session that is already open in another pi no longer takes its monitors and loops away, and quitting that second pi no longer stops the commands.
  The second pi says once which process has them, and takes over by itself after that process has ended.
- A session whose monitors were taken anyway, by a pi with 0.5.0 or older, now says so.
  It takes them back once the other pi has quit; a command that was stopped meanwhile then wakes its `onDone` with `reason=lost`.
- `monitor:finished` can carry `status: "stopped"` with `reason: "displaced"` and no `waitId`: this pi no longer watches the command, which may still be running.
- A session that never makes a loop no longer leaves an empty loop file in `~/.pi/loops`.

## 0.5.0

- `pi-todo-monitor/api` exports `pendingMonitorWakes(sessionId)`: which monitors of a session that ended without a quit are finished while their `onDone` or `onSignal` wake still waits.
  It only reads, and answers `"unknown"` when a record is locked or damaged.
- The saved record of a monitor now keeps the first 200 characters of its description.

## 0.4.0

- With `tool_search`, pi loads `LoopUpdate` on request or when a dynamic loop starts, resumes or wakes.
  `MonitorUpdate` stays available from the start so the agent can renew a silent job’s timeout as it makes progress.

## 0.3.1

- A busy, failing or full monitor database no longer ends pi.
  Timers and event handlers skip that turn and try again, less often while the problem lasts. Wakes that come due meanwhile arrive once, after the database answers.
  Several events for the same loop during that time count as one fire.
- After about a minute without the database, the session says so once. A damaged database file is reported at once, with what to do.
- Tools and transfers wait up to three seconds for the database and then fail with a plain message. `MonitorCreate` does not start its command in that case.
- The database now uses SQLite's write-ahead log, so sessions that read no longer block the one that writes.
  This needs a SQLite without the WAL-reset fault (3.51.3 or later, 3.50.7 or later in 3.50, 3.44.6 or later in 3.44); with an older one the file stays as it is.
  Sessions on 0.2.0 or 0.3.0 can keep using the same file.
- If pi quits while the database does not answer, running commands are left alone, and the next start of that session picks them up.
- A rotation keeps trying for about eight seconds to name its successor. If that fails, the old session says how to get its work back.

## 0.3.0

- `/reload` no longer stops running monitors.
  The command goes on, and the session keeps its monitor ids, `onDone` prompts, loops and pending wakes. A command that ends during the reload wakes the session once afterwards.
- `todo-monitor:reload` tells other extensions whether a reload is safe for the monitors of this session.
- The reload that brings 0.3.0 in still stops them, because the older version runs it.

## 0.2.1

- Starting a command with `MonitorCreate` no longer wakes the agent once more after its turn: the tool already answered with the monitor.
  The `monitor:started` event stays as it was.

## 0.2.0

- Include the same `waitId` and `monitorId` in `monitor:started` and `monitor:finished` so the ledger can match a command that finishes in a successor session.
- Preserve the scheduled deadline (`dueAt`) across transfers and show it alongside the actual fire time (`timestamp`) in scheduled wakes.
- Let a coordinator defer queued wakes through `todo-monitor:before-delivery` v1 while it verifies a transfer.
  See [rotation with pi-todo-ledger](docs/REFERENCE.md#coordinating-rotation-with-pi-todo-ledger) for the order of claims and cancellations.

## 0.1.0

- Fork `pi-loop-monitor` 0.2.8 as `pi-todo-monitor` under the original MIT license.
- Load TypeScript sources on Pi reload and keep the compiled Node exports, including `pi-todo-monitor/api`.
- Test the published file layout, tool registrations, and compatibility with existing loop snapshots.

## Upstream history: pi-loop-monitor

### 0.2.8 - 2026-10-17

- Replace queued per-event monitor signal wakes with one latest-state mailbox per monitor subscription and a compatible idle digest; consecutive identical reported states no longer enqueue notification work.
- Drop queued monitor and loop notices when their source is stopped, paused, deleted, explicitly completed, or automatically expired, while preserving automatic one-shot completion receipts and monitor output history.
- Revalidate pending notices at delivery against their source lifecycle: expired loops, advanced dynamic iterations, paused/stopped monitors, and dismissed terminal wakes are dropped without replaying stale instructions; `MonitorStop` can dismiss a pending terminal wake for an already-finished or pruned monitor.

### 0.2.7 - 2026-10-17

- Prepare the dedicated full-output monitor feature for npm distribution under a fresh patch version; runtime behavior is unchanged from 0.2.6.

### 0.2.6 - 2026-10-16

- Open a dedicated live output window for a selected monitor, with Escape returning to the loops and monitors overview.
- Capture complete command stdout/stderr in private temporary logs, with wrapped history browsing and bounded in-memory reads.
- Preserve blank lines, long lines, and partial output; sanitize terminal controls and clean up logs with the monitor lifecycle.

### 0.2.5 - 2026-10-05

- Upgrade Pi development dependencies to 1.0.2 to resolve vulnerable shrinkwrapped `brace-expansion` and `undici` copies.
- Keep runtime peer requirements and the full prepublish audit gate unchanged.

### 0.2.4 - 2026-10-05

- Keep one monitor subscribed to all Herdr worker state changes with `herdrPaneId` and `onSignal`.
- Wake on every JSONL command-reported outcome without ending the monitor or overwriting earlier queued signals.
- Clean up signal subscriptions on monitor termination and wake on Herdr connection failures.

### 0.2.3 - 2026-09-28

- Pass an optional command-reported JSONL outcome separately from the monitor's process status and exit code.
- Show reported outcomes in monitor listings and dashboard, completion events, and `onDone` wakes.

### 0.2.2 - 2026-09-12

- Enforce `readOnly` loop wakes through the reusable Pi Ask guard instead of relying only on prompt instructions.
- Restrict dynamic read-only wakes to `LoopUpdate` calls for the firing loop and fail closed when the guard is unavailable.

### 0.2.1 - 2026-09-09

- Store loop state centrally under `~/.pi/loops/` instead of repository-local `.pi/loops/`.
- Make loops strictly session-scoped, remove project and memory-only scopes, and remove custom shared store paths.

### 0.2.0

- Added `/monitors`, a Pi BTW-style top-centered overlay for viewing loops and background monitors while keeping the chat visible.
- Added live details, responsive keyboard navigation, loop pause/resume/delete actions, and monitor stop actions with destructive-action confirmation.
- Hardened monitor shutdown coordination, loop resume guards, overlay cleanup, terminal-output sanitization, and configurable keybinding hints.

### 0.1.1

- Dynamic goal loops created with `/loop <goal>` no longer default to `maxFires: 20`; they run unbounded unless a fire limit is passed explicitly (e.g. via `LoopCreate` `maxFires`).

### 0.1.0

- Initial private release of `pi-loop-monitor`.
- Retained cron, event, hybrid, and dynamic loop controllers, persistence, idle-safe notifications, expiry, and lifecycle fencing.
- Retained background monitors, structured progress, inactivity timeouts, process-tree teardown, and direct `onDone` wakes.
- Removed all non-loop and non-monitor runtime, storage, tool, command, API, documentation, test, benchmark, and packaging surfaces.
