import type { ExtensionAPI, ExtensionContext, SessionStartEvent } from "@earendil-works/pi-coding-agent";
import type { JobManager } from "../jobs/manager.ts";
import type { CronScheduler } from "../scheduler.ts";
import type { LoopStore } from "../store.ts";
import type { TriggerSystem } from "../trigger-system.ts";
import type { LoopEntry, LoopExpiryDisposition, LoopExpiryReason } from "../types.ts";
import { Custody, validSession, type Work } from "./custody.ts";
import type { NotificationRuntime } from "./notification-runtime.ts";
import { isReadOnlyWakeGuardAvailable } from "./read-only-guard-runtime.ts";

interface Options {
  pi: ExtensionAPI;
  monitors: JobManager;
  notices: NotificationRuntime;
  open(id: string): { store: LoopStore; scheduler: CronScheduler; triggers: TriggerSystem };
  setContext(ctx: ExtensionContext | undefined): void;
  paint(): void;
  current(): boolean;
  retire(): void;
  recover(): void;
  expire(entry: LoopEntry, disposition: LoopExpiryDisposition, reason: LoopExpiryReason): void;
}

/** The lifecycle hook is the only authority for the session identity. No bus
 * message supplies a file path, executable code, or a runtime generation. */
export function registerSessionRuntimeHooks(options: Options) {
  const { pi, monitors, notices, current } = options;
  let custody: Custody | undefined;
  let local: ReturnType<Options["open"]> | undefined;
  let sessionId: string | undefined;
  let identity: (() => string) | undefined;
  let heartbeat: ReturnType<typeof setInterval> | undefined;
  let closed = false;
  let ready = false;
  const active = () => !closed && (!sessionId || (ready && custody?.active() === true));
  function work(transferFrom?: string): Work {
    const jobs = monitors.refs();
    const unfinished = jobs.filter(job => !job.handled).map(job => job.waitId);
    for (const loop of local!.store.list()) if (loop.waitId) unfinished.push(loop.waitId);
    return { jobs, counter: monitors.counter, notifications: notices.snapshot(unfinished, transferFrom),
      clocks: local!.scheduler.snapshot(), debounce: local!.triggers.snapshot() };
  }
  function checkpoint() {
    if (ready && !closed && custody?.active()) custody.save(work());
  }
  function flush() {
    if (!current()) return;
    monitors.refresh();
    notices.late();
    local?.scheduler.pump(Date.now());
    void notices.flushPendingNotifications();
    options.paint();
  }
  function resume(saved?: Work) {
    const { store, triggers } = local!;
    const at = Date.now();
    store.snapshot();
    monitors.restore(saved?.jobs ?? [], saved?.counter ?? 1);
    notices.restore(saved?.notifications);
    ready = true;
    if (!saved || saved.clean) options.recover();
    for (const record of store.expireEntries(at)) options.expire(record.entry, record.disposition, record.reason);
    // Only an actual transfer or unexpected process death resumes subscriptions.
    if (!saved || saved.clean) for (const record of store.expireEventLoopEntries(at)) options.expire(record.entry, record.disposition, record.reason);
    // A crash can leave a retired one-shot in the JSON file after its wake
    // reached the outbox but before the controller was removed.
    for (const notice of saved?.notifications.pending ?? []) {
      if (notice.waitOnly || notice.readOnly || (notice.recurring && !notice.fireLimitReached)) continue;
      const entry = store.get(notice.loopId);
      if (entry?.waitId && notice.waitIds?.includes(entry.waitId)) store.delete(entry.id);
    }
    triggers.start(saved?.clean ? undefined : saved?.clocks, saved?.debounce);
    if (saved) {
      checkpoint();
      // Restore state synchronously; defer delivery until all startup listeners
      // (and the handoff sender on the same stack) can establish the owner.
      const owner = custody;
      setImmediate(() => { if (owner === custody && current()) flush(); });
    }
    options.paint();
  }
  function start(event: SessionStartEvent, ctx: ExtensionContext) {
    const id = ctx.sessionManager.getSessionId();
    if (sessionId === id && !closed) return;
    sessionId = id;
    identity = () => ctx.sessionManager.getSessionId();
    closed = false;
    ready = false;
    if (!validSession(id)) throw new Error("Invalid Pi session identity");
    options.setContext(ctx);
    local = options.open(id);
    const { store, triggers } = local;
    const hasWork = () => {
      const { history, pending } = notices.snapshot();
      return !!(store.list().length || monitors.refs().length || pending.length || history.length);
    };
    custody = new Custody({ id, file: ctx.sessionManager.getSessionFile(), start: event }, {
      active: hasWork,
      snapshot: () => ({ store: store.snapshot(), ...work(id) }),
      unresolved() {
        const issues = monitors.unresolved();
        if (!notices.reconcile()) issues.push("A wake is awaiting its Pi session entry; retry after settlement");
        for (const loop of store.list()) {
          const trigger = loop.trigger;
          const dedicated = trigger.type === "event" && trigger.filter && ["monitor:signal", "monitor:done", "monitor:timeout"].includes(trigger.source);
          if ((loop.monitorWaitId || dedicated) && !monitors.refs().some(job => job.waitId === loop.monitorWaitId)) {
            issues.push(`Loop #${loop.id} lacks a verifiable monitor runner; inspect the original session`);
          }
        }
        return issues;
      },
      canAccept(bundle) {
        if (hasWork()) return "Destination already owns monitor work; use an empty successor";
        if ((bundle.store.loops.some(item => item.readOnly) || bundle.notifications.pending.some(item => item.readOnly)) && !isReadOnlyWakeGuardAvailable(pi)) {
          return "Load the read-only guard in the destination before claiming";
        }
        return undefined;
      },
      freeze() {
        ready = false;
        triggers.stop();
        monitors.detach();
        notices.restore();
        if (store.list().length) store.install({ nextId: store.snapshot().nextId, loops: [] });
        options.paint();
      },
      install(bundle) {
        triggers.stop();
        store.install(bundle.store);
      },
    });
    custody.start(resume);
    heartbeat = setInterval(() => { if (current()) flush(); }, 30_000);
    heartbeat.unref();
  }
  pi.events.on("todo-monitor:transfer", raw => {
    if (!closed && sessionId && identity?.() === sessionId) custody?.answer(raw, resume);
  });
  // Asked before a reload from outside: do this session's monitors and loops survive it?
  pi.events.on("todo-monitor:reload", raw => {
    if (current() && !monitors.unresolved().length) (raw as { out?: unknown }).out = { ok: true, keeps: true };
  });
  pi.events.on("todo:changed", (data: unknown) => {
    const change = data as { v?: number; sessionId?: string; tasks?: unknown };
    if (change?.v === 1 && change.sessionId === sessionId && current()) notices.changed(change.tasks);
  });
  pi.on("session_start", start);
  pi.on("turn_start", (_event, ctx) => {
    if (!current()) return;
    options.setContext(ctx);
    local?.scheduler.pump(Date.now());
  });
  pi.on("before_agent_start", (_event, ctx) => { if (current()) options.setContext(ctx); });
  pi.on("agent_start", (_event, ctx) => {
    if (closed) return;
    notices.syncRuntimeState({ agentRunning: true, hasPendingMessages: ctx.hasPendingMessages() });
    options.setContext(ctx);
  });
  pi.on("agent_end", (_event, ctx) => { if (!closed) options.setContext(ctx); });
  pi.on("agent_settled", async (_event, ctx) => {
    if (closed) return;
    options.setContext(ctx);
    notices.syncRuntimeState({ agentRunning: false, hasPendingMessages: ctx.hasPendingMessages() });
    if (!current()) return;
    monitors.refresh();
    notices.reconcile();
    notices.late();
    await notices.flushPendingNotifications({ ignorePendingMessages: true });
    if (!current()) return;
    await notices.flushPendingNotifications({ ignorePendingMessages: true });
    if (!current()) return;
    options.retire();
    local?.scheduler.pump(Date.now());
  });
  pi.on("session_shutdown", async event => {
    if (closed) return;
    const stop = active();
    // A reload keeps the session: leave the state a sudden exit would, and the
    // next runtime of this session picks up the same runners and wakes.
    const keep = stop && (event as { reason?: string }).reason === "reload";
    if (keep) { notices.reconcile(); checkpoint(); }
    closed = true;
    clearInterval(heartbeat);
    local?.triggers.stop();
    try {
      custody?.bind(event);
      if (keep) monitors.detach();
      else if (stop) {
        notices.reconcile();
        notices.clear("session_shutdown");
        options.retire();
        const history = notices.snapshot().history;
        await monitors.shutdown(jobs => {
          if (!custody?.active()) return false;
          custody.save(jobs.length || history.length ? { clean: true, counter: monitors.counter, jobs, clocks: {}, debounce: {},
            notifications: { history, pending: [], signals: [] } } : undefined);
          return true;
        });
      } else monitors.detach();
    } finally {
      custody?.close();
      options.setContext(undefined);
    }
  });
  return { active, checkpoint };
}
