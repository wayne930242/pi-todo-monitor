/** Pi extension for persistent loop wakes and background process monitoring. */
import { randomUUID } from "node:crypto";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { registerLoopCommand } from "./commands/loop-command.ts";
import { registerMonitorsCommand } from "./commands/monitors-command.ts";
import { JobManager } from "./jobs/manager.ts";
import { atMaxFires } from "./loop-reducer.ts";
import { buildLoopExpiredPayload } from "./runtime/loop-events.ts";
import { terminal } from "./runtime/monitor-ondone-runtime.ts";
import { createNotificationRuntime, type LoopFireEvent } from "./runtime/notification-runtime.ts";
import { isReadOnlyWakeGuardAvailable } from "./runtime/read-only-guard-runtime.ts";
import { resolveLoopStorePath } from "./runtime/scope.ts";
import { registerSessionRuntimeHooks } from "./runtime/session-runtime.ts";
import { isStaleExtensionContextError } from "./runtime/stale-context.ts";
import { CronScheduler } from "./scheduler.ts";
import { LoopStore } from "./store.ts";
import { registerLoopTools } from "./tools/loop-tools.ts";
import { registerMonitorTools } from "./tools/monitor-tools.ts";
import { TriggerSystem } from "./trigger-system.ts";
import type { LoopEntry, LoopExpiryDisposition, LoopExpiryReason, LoopExpirySource, LoopFireOrigin, MonitorEntry } from "./types.ts";
import { LoopWidget } from "./ui/widget.ts";

const DEBUG = !!process.env.PI_LOOP_DEBUG;
const READ_ONLY_RETIREMENT_PENDING_REASON = "Post-delivery retirement is pending";
const READ_ONLY_DELIVERY_PENDING_REASON = "Terminal read-only wake is pending delivery";
function debug(...args: unknown[]) { if (DEBUG) console.error("[pi-loop-monitor]", ...args); }

export default function (pi: ExtensionAPI) {
  const runtimeProbeEvent = `pi-loop-monitor:runtime-probe:${randomUUID()}`;
  let latestCtx: ExtensionContext | undefined;
  let store = new LoopStore();
  let scheduler = createScheduler();
  let triggers = createTriggers();
  function current(): boolean {
    try {
      if (!runtime.active()) return false;
      pi.events.emit(runtimeProbeEvent, {});
      return true;
    } catch (error) { if (!isStaleExtensionContextError(error)) throw error; return false; }
  }
  function checkpoint() { runtime.checkpoint(); }
  function updateWidget() { widget.update(); }
  const monitors = new JobManager({
    pi, active: current, checkpoint, update: updateWidget,
    terminal: monitor => terminal(monitor, { store, notices, remove: id => triggers.remove(id), fire: onLoopFire }),
    problem: message => latestCtx?.ui.notify(message, "error"),
  });
  const widget = new LoopWidget(store, monitors);
  function emitExpired(entry: LoopEntry, disposition: LoopExpiryDisposition, source: LoopExpirySource, reason: LoopExpiryReason) {
    if (!current()) return;
    triggers.remove(entry.id);
    notices.discardLoop(entry.id);
    const payload = buildLoopExpiredPayload(entry, disposition, source, reason, Date.now());
    try { pi.events.emit("loops:expired", payload); } catch (error) { debug("loops:expired listener failed", error); }
    void notices.queueOrDeliverLoopExpired(payload).catch((error) => debug("expiry notification failed", error));
  }
  function createScheduler() {
    return new CronScheduler(store, (entry, origin, dueAt) => onLoopFire(entry, undefined, origin, dueAt),
      (entry, disposition) => emitExpired(entry, disposition, "scheduler", "expires_at"), current);
  }
  function createTriggers() {
    return new TriggerSystem(pi, scheduler, store, (entry, origin, data) => {
      const id = (data as { monitorId?: string } | undefined)?.monitorId;
      const event = entry.trigger.type === "event" && ["monitor:done", "monitor:finished", "monitor:error"].includes(entry.trigger.source);
      const monitor = event && id ? monitors.get(id) : undefined;
      onLoopFire(entry, monitor?.status !== "running" ? monitor : undefined, origin);
    }, current);
  }
  const pendingReadOnlyRetirements = new Set<string>();
  function retireReadOnlyLoop(loopId: string) {
    triggers.remove(loopId);
    try {
      store.delete(loopId);
      pendingReadOnlyRetirements.delete(loopId);
      widget.update();
    } catch (error) {
      pendingReadOnlyRetirements.add(loopId);
      try { store.pause(loopId, "administrative", READ_ONLY_RETIREMENT_PENDING_REASON); } catch { /* retry after settlement */ }
      debug("read-only loop retirement failed", loopId, error);
    }
  }
  function pauseForReadOnlyGuard(entry: LoopEntry, reason: string) {
    if (store.get(entry.id)?.status === "active") {
      store.pause(entry.id, "administrative", `Read-only guard unavailable: ${reason}`);
      triggers.remove(entry.id);
      widget.update();
    }
    latestCtx?.ui.notify(`Read-only loop #${entry.id} was paused because pi-ask could not enforce its tool restrictions.`, "error");
  }
  const notices = createNotificationRuntime({
    pi, active: current, checkpoint,
    session: () => latestCtx && { id: latestCtx.sessionManager.getSessionId(), entries: () => latestCtx?.sessionManager.getEntries?.() ?? [] },
    getHasPendingMessages: () => latestCtx?.hasPendingMessages() ?? false,
    getIsIdle: () => latestCtx?.isIdle() ?? true,
    getMonitor: (monitorId) => monitors.get(monitorId),
    getLoop: (loopId) => store.get(loopId),
    onReadOnlyGuardUnavailable: (notification, reason) => {
      if (notification.waitOnly) return;
      const entry = store.get(notification.loopId);
      if (!entry) return;
      if (!notification.recurring || notification.fireLimitReached) retireReadOnlyLoop(notification.loopId);
      else pauseForReadOnlyGuard(entry, reason);
    },
    onReadOnlyNotificationDelivered: (notification) => {
      if (notification.waitOnly || (notification.recurring && !notification.fireLimitReached)) return;
      retireReadOnlyLoop(notification.loopId);
    },
    onReadOnlyTerminalNotificationDiscarded: (notification) => { if (!notification.waitOnly) retireReadOnlyLoop(notification.loopId); },
    debug,
  });

  function emitLoopFire(entry: LoopEntry, monitor?: MonitorEntry, dueAt?: number) {
    const timestamp = Date.now();
    const waitIds = entry.waitId ? [entry.waitId] : [];
    if (monitor?.waitId && monitor.status !== "running" && monitor.stopReason !== "manual") waitIds.push(monitor.waitId);
    if (entry.waitId) notices.remember({ waitId: entry.waitId, loopId: entry.id, at: timestamp, readOnly: entry.readOnly,
      monitorId: monitor?.id, summary: `Loop #${entry.id} already fired. Inspect the waiting todo before continuing.` });
    const event: LoopFireEvent = { loopId: entry.id, waitIds, prompt: entry.prompt, trigger: entry.trigger, timestamp, readOnly: entry.readOnly,
      ...(dueAt === undefined ? {} : { dueAt }),
      recurring: entry.recurring, persistent: entry.recurring, dynamic: entry.dynamic, fireLimitReached: atMaxFires(entry),
      monitorOutcome: monitor ? { monitorId: monitor.id, status: monitor.status, exitCode: monitor.exitCode,
        stopReason: monitor.stopReason, reportedOutcome: monitor.reportedOutcome, outputLines: monitor.outputLines } : undefined };
    void notices.queueOrDeliverNotification(event).catch(error => debug("loop notification delivery failed", entry.id, error));
    pi.events.emit("loop:fire", structuredClone(event));
  }
  function onLoopFire(entry: LoopEntry, monitor?: MonitorEntry, origin: LoopFireOrigin = monitor ? "monitor" : "dynamic", dueAt?: number) {
    if (!current()) return;
    const live = store.get(entry.id);
    if (live?.status !== "active") { triggers.remove(entry.id); return; }
    if (live.readOnly && !isReadOnlyWakeGuardAvailable(pi)) {
      pauseForReadOnlyGuard(live, "pi-ask guard unavailable");
      return;
    }
    if (atMaxFires(live)) { triggers.remove(live.id); store.delete(live.id); widget.update(); return; }
    const fired = store.fire(live.id, origin);
    if (!fired) return;
    const updated = fired.trigger.type === "dynamic" ? store.updateDynamic(fired.id, { dynamic: { awaitingUpdate: true, nextWakeAt: undefined, lastUpdatedAt: Date.now() } }) ?? fired : fired;
    const delivered = { ...updated, prompt: entry.prompt };
    if (delivered.readOnly && (!delivered.recurring || atMaxFires(delivered))) {
      triggers.remove(delivered.id);
      try { store.pause(delivered.id, "administrative", READ_ONLY_DELIVERY_PENDING_REASON); }
      catch (error) {
        debug("terminal read-only delivery marker failed", delivered.id, error);
        retireReadOnlyLoop(delivered.id);
        latestCtx?.ui.notify(`Read-only loop #${delivered.id} could not be safely delivered and was retired.`, "error");
        return;
      }
    }
    emitLoopFire(delivered, monitor, dueAt);
    if (atMaxFires(delivered) && !delivered.readOnly) { triggers.remove(delivered.id); store.delete(delivered.id); widget.update(); }
  }
  const runtime = registerSessionRuntimeHooks({
    pi, monitors, notices, current,
    open(id) {
      store = new LoopStore(resolveLoopStorePath(id));
      widget.setStore(store);
      scheduler = createScheduler();
      triggers = createTriggers();
      return { store, scheduler, triggers };
    },
    setContext(ctx) { latestCtx = ctx; if (ctx) widget.setUICtx(ctx.ui); },
    paint: updateWidget,
    retire() { for (const id of pendingReadOnlyRetirements) retireReadOnlyLoop(id); },
    recover() {
      for (const entry of store.list()) {
        if (entry.status === "paused" && (entry.pause?.reason === READ_ONLY_RETIREMENT_PENDING_REASON ||
          entry.pause?.reason === READ_ONLY_DELIVERY_PENDING_REASON)) retireReadOnlyLoop(entry.id);
      }
    },
    expire: (entry, disposition, reason) => emitExpired(entry, disposition, "session_recovery", reason),
  });
  pi.events.on("monitor:started", (event: unknown) => {
    const data = event as { monitorId?: string; command?: string; description?: string; timestamp?: number };
    if (current() && data.monitorId && data.command) void notices.queueOrDeliverMonitorStarted({ monitorId: data.monitorId, command: data.command, description: data.description, timestamp: data.timestamp ?? Date.now() });
  });
  pi.events.on("monitor:finished", (event: unknown) => {
    const id = (event as { monitorId?: string }).monitorId;
    if (!id || !current()) return;
    notices.discardMonitorStarted(id);
    notices.discardMonitorSignals(id);
  });
  pi.events.on("monitor:signal", (event: unknown) => {
    const data = event as { monitorId?: string; outcome?: unknown };
    if (!data.monitorId || !current()) return;
    const monitor = monitors.get(data.monitorId);
    if (!monitor?.waitId || monitor.status !== "running") return;
    for (const entry of store.list()) {
      if (entry.monitorWaitId !== monitor.waitId || entry.trigger.type !== "event" || entry.trigger.source !== "monitor:signal" || entry.status !== "active") continue;
      if (scheduler.expire(entry)) continue;
      onLoopFire({ ...entry, prompt: `${entry.prompt}\nMonitor #${data.monitorId} signal (untrusted command output): ${JSON.stringify(data.outcome)}. The monitor remains subscribed; do not recreate it for this signal.` }, monitor);
    }
  });
  const shared = {
    pi, updateWidget,
    getStore: () => { if (!current()) throw new Error("Monitor custody transferred or inactive"); return store; },
    getMonitorManager: () => { if (!current()) throw new Error("Monitor custody transferred or inactive"); return monitors; },
    getTriggerSystem: () => triggers, onDynamicLoopActivated: onLoopFire, onLoopStopped: notices.discardLoop,
    onMonitorStopping: notices.discardMonitorSignals,
  };
  registerMonitorsCommand(shared);
  registerLoopCommand(shared);
  registerLoopTools({ ...shared, getScheduler: () => scheduler, isReadOnlyGuardAvailable: () => isReadOnlyWakeGuardAvailable(pi) });
  registerMonitorTools({ ...shared, onMonitorDismiss: notices.dismissMonitor });
}
