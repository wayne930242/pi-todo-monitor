# pi-todo-monitor reference

## Compatibility

Pi loads `./src/index.ts` from the package manifest.
The package root and `pi-todo-monitor/api` export compiled JavaScript and TypeScript declarations.
The API exports `LoopStore`, `resolveLoopStorePath`, `pendingMonitorWakes`, and the loop and monitor types.
The extension keeps the `pi-loop-monitor` message type and guard identifiers, the `PI_LOOP_DEBUG` setting, and the session file format from `pi-loop-monitor` 0.2.8.

## Ownership

`LoopStore` keeps each session's controllers in `~/.pi/loops/loops-<session-id>.json`.
A private directory, `~/.pi/loops/monitor-v1/`, holds the SQLite custody record and one directory per monitor.
Only the current session runtime can change its work or send a wake.
After a reload, the new runtime of the same Pi process supersedes the old one.
Use one local filesystem and one Pi writer per session file.

### One session in two Pi processes

The custody record names the Pi process that owns a session by its pid and start time.
A second Pi that opens the session while that process lives gets no monitors and loops.
It says so once with the pid, its monitor and loop tools refuse with the same message, and its quit stops nothing.
It asks again at every tool call and at growing intervals of up to 30 seconds, and takes over once the first process has ended or left the session.
Windows does not tell the start time cheaply, so there a reused pid holds the session until that process ends.

Versions up to 0.5.0 record no process and take a session without asking.
A Pi that starts takes over from such a record, because it cannot tell whether its owner still lives; reload running sessions after an upgrade.
A session that such a version takes over lets go of its monitors, says so once, and emits `monitor:finished` with `status: "stopped"`, `reason: "displaced"` and no `waitId` for each of them.
That event does not mean that the command ended.
When the other Pi has quit, the session takes its work back and emits `monitor:started` again for commands that still run.
A command that the other Pi stopped ends as `reason=lost`.
If the other Pi was killed, run `/reload` in the session to get its work back.

### Database faults

All sessions of a user share the custody database, `custody.sqlite`.
The first session with a suitable SQLite switches it to write-ahead log mode: 3.51.3 or later, 3.50.7 or later in 3.50, or 3.44.6 or later in 3.44.
Other versions can corrupt a file in that mode, so they leave it as it is.
When the database is busy or fails, the session cannot tell whether it still owns its work, so it sends nothing and uses up no loop.
Timers and event handlers wait at most 100 ms per statement, then retry after 250 ms, doubling to every five seconds.
Each loop keeps the latest event that arrives meanwhile and fires once for it afterwards, which counts once toward `maxFires`.
Tools, commands, transfer requests and session start or end wait up to three seconds per statement.
After about a minute the session shows one error message.
A damaged file is reported at once; replacing it loses the pending wakes and the tracking of running commands.
If the database does not answer when a session ends, its commands keep running and the next start of that session picks them up.
Events still held only in memory at that point are lost.
If a session reloads during an outage before anything of it was ever saved, its event loops are retired and must be created again.
A rotation tries for about eight seconds at shutdown to name its successor.
If it cannot, the claim is refused: reopen the source session and send `abort` with the transfer ID.

## Transfer and recovery

A coordinating extension emits `pi.events.emit("todo-monitor:transfer", q)` with `{ v: 1, op, mode, from, to?, transferId? }`.
The active runtime sets `q.out` synchronously to `{ ok, active?, transferId?, unresolved? }`.
Session IDs are exact Pi IDs, not prefixes or paths.
The reply contains no commands or output.

```mermaid
stateDiagram-v2
    local --> offered: prepare
    aborted --> offered: prepare
    offered --> aborted: abort
    offered --> claimed: claim
```

1. The source calls `probe` to check for work, including paused loops and pending notices.
   If `active` is false, there is nothing to prepare.
   A missing reply or `ok: false` does not authorize closing the source.
2. `prepare` records the schedules, pending wakes and runner identities before the source stops delivering.
   For `mode: "handover"`, the source names `to`.
   For `mode: "rotate"`, it omits `to`; Pi's `session_shutdown` must name the new session file, and `session_start` in the successor must name the previous file.
3. The designated successor calls `claim` with `from` and `to`.
   Rotation also requires the UUID returned by `prepare`.
   A claim and an `abort` compete in one SQLite transaction.
   If the successor exits while installing the schedule file, reopening that session finishes the installation from the saved snapshot.
4. The source can check `receipt` with `to` and `transferId` or cancel an unclaimed offer with `abort` and `transferId`.
   A retry of the same operation cannot create a second owner.
   After a claim, the source cannot take the work back, even if the reply arrives late.
   Reopening that source still leaves its monitor tools disabled.
   Use the successor or a fresh session for new work.

Keep both session files until adoption is confirmed.
A missing runner, a pending stop, an unconfirmed Pi message, a nonempty destination or a missing read-only guard can block a transfer.
Inspect the original job and retry the same transfer after resolving the reported problem.
Never rerun a command to recover its monitor.
On `/reload` the runners go on, and the same session picks up its monitors, loops and pending wakes afterwards.
To ask before a reload from outside, emit `todo-monitor:reload` with an empty object: `out` becomes `{ ok: true, keeps: true }` when every monitor can be picked up again, and stays unset otherwise.
On an ordinary quit or switch without a prepared offer, the owner asks each runner to stop.
It records which stops remain unconfirmed before removing the other jobs' files.
If Pi exits during shutdown, reopen the session to check those jobs.

### Coordinating rotation with pi-todo-ledger

On the source, call `prepare` on `todo-monitor:transfer` to freeze monitor delivery before calling `prepare` on `todo-ledger:transfer`.
If Pi cancels the replacement after ledger preparation, confirm the ledger's `abort` before aborting the monitor transfer and resuming work.
On the successor, confirm the ledger's `claim` and `receipt` before claiming the monitors.
The monitor claim can emit the only `monitor:finished` event for a command, and a locked ledger cannot record it.

Before attempting to deliver queued notices, the monitor emits `todo-monitor:before-delivery` on `pi.events` with `{ v: 1, sessionId, defer: false }`.
If `v` is 1 and `sessionId` matches a session with an unresolved transfer, its coordinator sets `defer = true` on the same object before `emit` returns.
The monitor keeps the notices queued and checks again on `agent_settled` or the next heartbeat.
To let a held user message go first, keep deferring until the coordinator has verified the other participants and released that message.
Without a deferral, the usual delivery checks apply.

Deferral grants no control over the session and does not suspend completion events or scheduled fires.
It cannot replace the ledger checks above.

## Todo waits

The create and list tools expose `monitor:<uuid>` and `loop:<uuid>` using lowercase UUIDv4 values.
`monitor:started` and `monitor:finished` carry the same `monitorId` and `waitId` even when the command finishes in a successor session.
The ledger needs both fields to match a result across sessions.
Let commands started under 0.1.0 finish in their original session before upgrading, since their start events omit `waitId`.

Existing loop files receive identities under the loop store lock.
The monitor reads the active ledger's `todo:waits` reply and rechecks it on `todo:changed` and at delivery.
Only an exact link with a nonempty todo UID routes a wake.
A pending completion, matching event loops and the linked todos share one wake when their tool restrictions agree.
Pi's custom message records the notice IDs and the todo UIDs; recovery checks those entries before resending queued work.
A new UID linked after completion can still wake during the seven-day history window.
A plain-text wait never starts a command or creates a schedule.

## Loops

Triggers are cron, event, hybrid, or dynamic.
Loops can be active or paused and may have an administrative or controller-limit pause record.
An ordinary session restart retires old event and hybrid subscriptions.
A transfer preserves subscriptions, paused controllers, pending debounce timers and the next scheduled fire.
Retirement invalidates queued nonterminal wakes for that source, emits `loops:expired`, and queues a hidden expiry notification for idle delivery.

For a scheduled wake, `loop:fire` reports the original deadline in `dueAt` and the actual fire time in `timestamp`, both in milliseconds since the Unix epoch.
The wake text shows both times even if the schedule or the queued notice changed owners before delivery.
Event-driven and idle-only wakes omit `dueAt`.

Dynamic loops preserve goal, state, metrics, done criteria, iteration, and optional next wake time.
Each dynamic wake sets `awaitingUpdate`; `LoopUpdate` clears it or completes or pauses the controller with a compare-and-set guard.

Read-only wakes acquire guard protocol version 1 from the separately loaded `@abhishek944/pi-ask` extension before notification delivery.
The guard narrows active tools and enforces the same rules again at `tool_call`.
Approved tools are repository reads, bounded web lookups, `LoopList`, and `MonitorList`; dynamic wakes additionally receive `LoopUpdate` constrained to the firing loop ID.
Guard acquisition is acknowledged synchronously.
A busy guard leaves the wake queued until the active restricted run settles.
A missing or invalid guard fails closed: creation is rejected when possible, and recovered loops are paused instead of delivered unrestricted.
Pi Ask owns restoration on `agent_settled` and session shutdown.

Loop persistence uses PID locks with stale-owner detection, unique temporary snapshots, file and directory fsync, atomic rename, and previous-snapshot recovery.
Corruption fails visibly when no valid snapshot remains.

## Pending wakes of an ended session

`pendingMonitorWakes(sessionId)` lists the finished monitors of a session whose wake has not reached its agent.
Call it from another process, and only for a session whose pi has ended: the records of a live session look the same.

| Answer | Meaning |
|---|---|
| `[]` | No wake is pending, or the session quit cleanly or handed its work over |
| `PendingMonitorWake[]` | One row per monitor, oldest first: `waitId`, `monitorId`, `description?`, `ended`, `exitCode?`, `at` |
| `"unknown"` | A record is locked, damaged or cannot be read |

`ended` is `completed`, `error`, `timeout` or `lost`, and `at` is the end in milliseconds since the Unix epoch, or the last heartbeat for `lost`.
Only monitors with `onDone` or `onSignal` count.
One with `onSignal` alone counts when it was lost or timed out before the session ended, because nothing else about its end wakes the agent.
Running monitors and monitors stopped by hand are left out.

The call waits at most 200 ms for a lock.
It takes no ownership and changes no record; the next start of the session delivers the wake as usual.
SQLite itself may still create or update `custody.sqlite-shm` and an empty `custody.sqlite-wal` beside the database, as for any reader of its write-ahead log.
`lost` rests on one look at the heartbeat, and a runner can miss it for some seconds after the machine sleeps.
Act on `lost` only when a second call a minute later returns it again.

## Interactive dashboard

`/monitors` opens a top-centered overlay in interactive mode, leaving Pi's main chat visible behind it.
It reads live snapshots through `LoopStore` and `JobManager`.
The dashboard can pause, resume, or delete loops, and stop running monitors.
Destructive stop and delete actions require confirmation.
Enter or Space on a monitor replaces the overview with an isolated output screen; Escape returns to the overview and preserves selection.
Output wraps and supports line and page scrolling, Home to the beginning, and End to resume live following.
Loop details toggle inline.
Closing the overview returns focus to Pi's main TUI.

## Monitors

Each detached runner receives the original command through an inherited file descriptor and writes its result by atomic rename.
Only that runner signals its own command group.
The successor reads the result and requests a stop or progress update through private files.
The transfer contains no process ID to signal or command to execute.
Manual stop sends TERM and then KILL after five seconds when needed.
Output and progress renew the inactivity timeout.

The runner updates its record at least once every ten seconds, even for a quiet command.
If the record is a minute old, the owner gives the runner another twelve seconds to respond after a possible system sleep.
If it still gets no update, `MonitorList` shows `error` with `reason=lost` and no exit code.
The command may still be running.
Check its effects before deciding whether to retry it.
A late result cannot reverse that status or send a second wake.

`MonitorOutputLog` appends raw stdout and stderr buffers in arrival order before decoding, filtering or truncation.
`MonitorList` reads a bounded 200-line tail.
The dashboard reads UTF-8-safe pages of at most 64 KiB through `readOutput(id, offset?)`; omitting the offset selects the tail.
The output screen strips terminal escape sequences and escapes remaining controls.
Capture failures appear without terminating the command.
Full capture uses disk space proportional to output.
The active owner removes logs on pruning (15 minutes after termination) or normal shutdown.

`onDone` creates a one-shot controller bound to the monitor UUID.
Without `onDone`, an enabled inactivity timeout still alerts the owner on timeout or loss of the runner.
A command may emit JSONL `{"monitorOutcome":{"status":"blocked","message":"Waiting for approval"}}`.
The last valid report is untrusted and separate from the process status and exit code.
`MonitorList`, completion events and `onDone` include it.

`onSignal` creates a recurring signal controller for the monitor.
A new state replaces any pending state; consecutive identical `status` and `message` pairs add no notification work.
Compatible monitor states share one idle digest; read-only, dynamic, and ordinary loop notices stay separate.
Intermediate events remain in the monitor output.
Terminal cleanup deletes the signal controller and drops queued signals.
Calling `MonitorStop` on a finished monitor dismisses its queued terminal receipt, including after pruning.
Signal controllers retain ordinary pause, delete and expiry behavior.

`herdrPaneId` selects a long-lived command connected to the Herdr socket API `events.subscribe` with a pane-scoped `pane.agent_status_changed` subscription.
It requires `onSignal`, defaults to no inactivity timeout, and automatically creates a terminal wake for connection failures.
A handover reuses the same subscription without replaying commands or reconnecting to Herdr.

Events: `monitor:started`, `monitor:output`, `monitor:signal`, `monitor:finished`, `monitor:done`, `monitor:error`, `loop:fire`, and `loops:expired`.
See [one session in two Pi processes](#one-session-in-two-pi-processes) for `monitor:finished` with `reason: "displaced"`.

## Limits

- 25 stored loops per session, including paused and monitor wake loops
- 25 running monitors
- seven-day loop lifetime
- five-minute default monitor inactivity timeout

`LoopCreate.maxFires` is an optional per-loop fire-count limit (integer >= 1), separate from the hard 25-loop capacity.
When omitted, there is no fire-count limit; other lifecycle conditions still apply.
