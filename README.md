# pi-todo-monitor

Schedule a Pi agent to wake on a timer or event, or have it check a background command when the command finishes.
This MIT-licensed fork of [pi-loop-monitor](https://github.com/abhishek944/pi-loop-monitor) 0.2.8 keeps the same tools and session files.
See [NOTICE](NOTICE) for the upstream revision and license history.

## Installation

Use Node.js 22.19.0 or newer and Pi 0.84.3 or newer.
For read-only wakes, install and load `@abhishek944/pi-ask` 0.2.0 or newer.

If switching from `pi-loop-monitor`, remove its entry first with `pi remove` and the source shown by `pi list`.
Loading both packages registers the same tools twice.

```bash
pi install npm:pi-todo-monitor
```

Run `/reload` in Pi after installation.
The new package reads the existing files under `~/.pi/loops/` without a migration.
A reload keeps running monitors, loops and pending wakes; quitting Pi or switching sessions stops the monitors.
If a session is open in two Pi processes, the first one keeps its monitors and loops until it ends.
The reload that installs 0.3.0 over an older version is still run by that version and stops them.
Finish any monitors started by the older extension before switching: it has no runner to hand over.

## Surface

Commands:

- `/loop` — create and manage scheduled, event, hybrid, and dynamic loops
- `/monitors` — open a BTW-style overlay for all loops and background monitors

Tools:

- `LoopCreate`, `LoopList`, `LoopUpdate`, `LoopDelete`
- `MonitorCreate`, `MonitorList`, `MonitorUpdate`, `MonitorStop`

## Examples

```text
/loop 5m check the deploy
/loop event build:done inspect the build result
/loop finish the release checklist

LoopCreate trigger="0 9 * * 1-5" prompt="Review weekday alerts" maxFires=10
LoopCreate trigger="idle" triggerType="idle" prompt="Finish the release checklist"
LoopUpdate id="1" status="continue" state="Tests pass" nextInterval="5m"
LoopList

MonitorCreate command="npm run build" onDone="Inspect the build result and fix failures"
MonitorCreate herdrPaneId="<worker-pane-id>" onSignal="Handle the worker's state change"
MonitorList
MonitorUpdate monitorId="1" current=50 total=100 message="Halfway"
MonitorStop monitorId="1"
/monitors
```

The `/monitors` dashboard uses the same top-centered overlay shape as `pi-btw`, so the main chat remains visible behind it. It refreshes live. Use arrows or `j`/`k` to select, then `Enter` to open a dedicated monitor output window (or toggle loop details). Output wraps and the complete captured command output is scrollable: arrows scroll, `PageUp`/`PageDown` page, `Home` goes to the beginning, and `End` follows live output. `Escape` returns to the overview; another `Escape` closes it. Overview actions remain `p` to pause/resume a loop, `s` twice to stop a monitor, and `d` twice to delete a loop.

Full stdout/stderr capture uses private files with bounded in-memory reads.
The owner removes logs when it prunes the monitor (15 minutes after termination) or shuts down normally.
An explicit handover keeps the runner and its log for the successor. They are not a durable archive. `MonitorList` still shows only a bounded tail. Herdr subscription monitors show subscription signals, not the worker's full transcript; use its Herdr tab for that.

`MonitorCreate.timeout` is an inactivity timeout. Output, JSONL progress, or `MonitorUpdate` renews it. `onDone` creates a direct one-shot loop wake after completion; it does not require another controller subsystem.

For Herdr workers, `herdrPaneId` plus `onSignal` keeps one monitor subscribed to state changes, including blocked, working, idle, and done. Confirm subscription readiness in `MonitorList` before prompting; stop the monitor explicitly when finished. Each monitor has one latest pending state: a newer `working`, `blocked`, `idle`, `done`, or `unknown` state replaces an older pending one, consecutive identical states do not wake again, and updates from several monitors share one idle digest. Intermediate states stay in the monitor output instead of replaying as separate wakes. Ordinary commands can opt into the same latest-state signals by printing JSONL `monitorOutcome` records and supplying `onSignal`. Stopping a monitor drops its queued signal wakes; calling `MonitorStop` for an already-finished monitor dismisses a pending terminal wake, including after its monitor record was pruned. See the usage guide for lifetime and disconnect behavior.

Recurring loops expire after seven days. Event and hybrid subscriptions from an earlier session are retired during recovery. Dynamic loops must call `LoopUpdate` once per wake.

Read-only loops use the shared guard provided by [`@abhishek944/pi-ask`](https://github.com/abhishek944/pi-ask) 0.2.0 or newer. Pi Ask must be installed and loaded. The guard removes mutating and unknown tools for the complete agent run, checks every tool call again before execution, and restores the previous tools after Pi fully settles. Dynamic read-only loops may call `LoopUpdate` only for the loop that fired. If the guard is missing, a new read-only loop is rejected and a recovered loop is paused rather than running without enforcement. A temporarily busy guard leaves the wake queued until the current restricted run settles.

## Waiting on a todo

`MonitorCreate` and `LoopCreate` return a `waitsOn` value, also shown by `MonitorList` and `LoopList`.
With `pi-todo-ledger` loaded, copy the whole value into the todo, for example:

```text
todo action="update" id=7 waitsOn="monitor:254e8f04-84f2-4af2-b1f7-3b256156cc64"
```

A monitor completion or loop wake names the waiting todos, even if their local numbers changed during a handover.
The link does not mark the todo complete.
A compatible handover or rotation moves ownership to one successor without running the command again.
See [transfer and recovery](docs/REFERENCE.md#transfer-and-recovery) before retrying an interrupted handoff.

## Node API

Pi loads `src/index.ts` on each reload.
Node consumers import the compiled extension from `pi-todo-monitor` or the store and its types from `pi-todo-monitor/api`:

```ts
import { LoopStore, resolveLoopStorePath } from "pi-todo-monitor/api";

const store = new LoopStore(resolveLoopStorePath("example-session"));
console.log(store.list());
```

## Development

```bash
npm ci
npm run check
npm test
npm pack --dry-run
npm run audit:all
git diff --check
```

`npm run check` runs Biome and the TypeScript checker.
`npm test` packs the extension and tests the archive as a Pi extension and a Node package.
`npm pack` builds `dist/` automatically.

See the [usage guide](docs/USAGE_GUIDE.md) and [reference](docs/REFERENCE.md).
