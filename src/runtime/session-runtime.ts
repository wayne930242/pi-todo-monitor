import type { ExtensionAPI, ExtensionContext, SessionShutdownEvent, SessionStartEvent } from "@earendil-works/pi-coding-agent";
import type { JobManager } from "../jobs/manager.ts";
import type { CronScheduler } from "../scheduler.ts";
import type { LoopStore } from "../store.ts";
import { enableUpdates } from "../tools/exposure.ts";
import type { TriggerSystem } from "../trigger-system.ts";
import type { LoopEntry, LoopExpiryDisposition, LoopExpiryReason } from "../types.ts";
import { Custody, CustodyUnavailable, refuseUnavailable, validSession, type Work } from "./custody.ts";
import type { NotificationRuntime } from "./notification-runtime.ts";
import { isReadOnlyWakeGuardAvailable } from "./read-only-guard-runtime.ts";
import { isStaleExtensionContextError } from "./stale-context.ts";

interface Options {
  pi: ExtensionAPI;
  monitors: JobManager;
  notices: NotificationRuntime;
  open(id: string): { store: LoopStore; scheduler: CronScheduler; triggers: TriggerSystem };
  setContext(ctx: ExtensionContext | undefined): void;
  paint(): void;
  current(): boolean;
  problem(message: string): void;
  retire(): void;
  recover(): void;
  expire(entry: LoopEntry, disposition: LoopExpiryDisposition, reason: LoopExpiryReason): void;
}

/** Runs a callback that pi or a timer calls, so that none can end the process.
 * While the database is unavailable the callback does nothing: state is retried
 * by the next tick. A callback that carries its own news is kept under its
 * `key`, the latest only: replaying many at once would freeze pi. */
export type Guard = (fn: () => void, key?: string) => void;

const RETRY_MIN_MS = 250;
const RETRY_MAX_MS = 5_000;
const TELL_AFTER_MS = 60_000;
const BIND_FOR_MS = 8_000;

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
  /** Opens the custody record; stays set until the database has let it. */
  let connect: ((asked: boolean) => void) | undefined;
  let outage: { since: number; until: number; delay: number; told: boolean; error: CustodyUnavailable } | undefined;
  let retry: ReturnType<typeof setTimeout> | undefined;
  /** Memory is ahead of the database. Nothing is sent or used up until it is not. */
  let unsaved = false;
  /** Clean-up that would lose a wake if pi ended before the wake is saved. */
  let finishing: Array<() => void> = [];
  const deferred = new Map<string, () => void>();
  let changedTasks: unknown; // The last list named by a todo:changed not handled yet.
  let settling = false;
  let patient = false; // An asked settle() also waits for what it replays.
  let depth = 0;
  let lastFault: string | undefined;
  // One answer serves everything that runs synchronously from here.
  let known: { mine?: boolean; saved?: boolean } | undefined;
  function answers() {
    if (!known) { known = {}; queueMicrotask(() => { known = undefined; }); }
    return known;
  }
  function later() {
    if (closed || retry) return;
    retry = setTimeout(() => { retry = undefined; guard(flush); }, Math.max(0, (outage?.until ?? 0) - performance.now()));
    retry.unref();
  }
  /** The only way to the database: a tick backs off, an asked call does not. */
  function ask<T>(waits: boolean, fn: (asked: boolean) => T): T {
    const asked = waits || patient;
    if (!asked && outage && performance.now() < outage.until) { later(); throw outage.error; }
    try {
      return fn(asked);
    } catch (error) {
      if (!(error instanceof CustodyUnavailable)) throw error;
      if (error !== outage?.error) {
        const delay = Math.min(RETRY_MAX_MS, outage ? outage.delay * 2 : RETRY_MIN_MS);
        outage = { since: outage?.since ?? Date.now(), told: !!outage?.told && error.damaged === outage.error.damaged, delay, until: performance.now() + delay, error };
        if (!outage.told && (error.damaged || Date.now() - outage.since >= TELL_AFTER_MS)) {
          outage.told = true;
          options.problem(error.damaged ? error.message : "The monitor database has been busy or unusable for a minute (~/.pi/loops/monitor-v1). Monitors and loops of this session wait for it; running commands go on. No wake is lost.");
        }
      }
      later();
      throw error;
    }
  }
  function fault(error: unknown) {
    if (isStaleExtensionContextError(error)) return;
    const message = error instanceof Error ? error.message : String(error);
    if (message !== lastFault) options.problem(`A monitor callback failed: ${message}`);
    lastFault = message;
  }
  /** Catch up before anything new: connect, save, then replay kept callbacks. */
  function settle(asked = false) {
    if (closed || !sessionId || settling) return;
    settling = true;
    patient = asked;
    try {
      connect?.(asked);
      if (unsaved && ready) checkpoint(asked, true);
      for (const [key, fn] of deferred) {
        try { fn(); } catch (error) {
          if (error instanceof CustodyUnavailable) throw error;
          fault(error);
        }
        deferred.delete(key);
      }
    } finally { settling = patient = false; }
  }
  const guard: Guard = (fn, key) => {
    depth++;
    try {
      if (depth === 1) settle();
      fn();
    } catch (error) {
      if (!(error instanceof CustodyUnavailable)) fault(error);
      else if (!closed) {
        if (key) { deferred.delete(key); deferred.set(key, fn); } // Last seen, last replayed.
        later();
      }
    } finally { depth--; }
  };
  function active(asked = false): boolean {
    if (closed) return false;
    if (!sessionId) return true;
    if (asked) settle(true);
    if (connect) throw outage?.error ?? new CustodyUnavailable();
    if (!ready || !custody) return false;
    const now = answers();
    if (now.mine === undefined) {
      const owner = custody;
      now.mine = ask(asked, waits => owner.active(waits));
      if (!unsaved) outage = undefined;
    }
    return now.mine;
  }
  /** The last look before a message leaves: another process may own it by now. */
  function verify() {
    known = undefined;
    return active();
  }
  function work(transferFrom?: string): Work {
    const jobs = monitors.refs();
    const unfinished = jobs.filter(job => !job.handled).map(job => job.waitId);
    for (const loop of local!.store.list()) if (loop.waitId) unfinished.push(loop.waitId);
    return { jobs, counter: monitors.counter, notifications: notices.snapshot(unfinished, transferFrom),
      clocks: local!.scheduler.snapshot(), debounce: local!.triggers.snapshot() };
  }
  /** Saves the state, or marks it for the next tick. `strict` callers must not
   * go on without the save. False when this runtime owns nothing to save. */
  function checkpoint(asked = false, strict = asked): boolean {
    if (closed) return false;
    if (!sessionId) return true;
    if (!ready || !custody) return false;
    const owner = custody, now = answers();
    now.saved = false;
    try {
      now.mine = now.saved = ask(asked, waits => owner.save(work(), waits));
      unsaved = false;
      outage = undefined;
      // A displaced runtime cleans nothing up: the work is its successor's.
      const run = finishing;
      finishing = [];
      if (now.mine) for (const fn of run) {
        try { fn(); } catch (error) { finishing.push(fn); fault(error); }
      }
      return now.mine;
    } catch (error) {
      if (!(error instanceof CustodyUnavailable)) throw error;
      unsaved = true;
      if (strict) throw error;
      return false;
    }
  }
  /** Before a loop is used up or a finished monitor is told, prove that the
   * database takes writes, so that the wake can be saved with it. */
  function writable(): boolean {
    if (!sessionId || known?.saved) return true;
    return checkpoint(false, true);
  }
  /** Runs `fn` once every queued wake is saved: now, or after the next save. */
  function afterSave(fn: () => void) {
    if (unsaved) finishing.push(fn);
    else if (known?.mine !== false) fn();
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
    connect = undefined;
    store.snapshot();
    monitors.restore(saved?.jobs ?? [], saved?.counter ?? 1);
    notices.restore(saved?.notifications);
    ready = true;
    answers().mine = true; // custody.start has just read our lease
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
    if (store.list().some(entry => entry.trigger.type === "dynamic")) {
      // A failed declaration must not freeze custody. The next turn and wake both retry it.
      try { enableUpdates(pi, true); } catch (error) { fault(error); }
    }
    triggers.start(saved?.clean ? undefined : saved?.clocks, saved?.debounce);
    if (saved) {
      checkpoint();
      // Restore state synchronously; defer delivery until all startup listeners
      // (and the handoff sender on the same stack) can establish the owner.
      const owner = custody;
      setImmediate(() => guard(() => { if (owner === custody && current()) flush(); }));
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
    unsaved = false;
    finishing = [];
    deferred.clear();
    outage = known = connect = changedTasks = undefined;
    if (!validSession(id)) throw new Error("Invalid Pi session identity");
    options.setContext(ctx);
    local = options.open(id);
    const { store, triggers } = local;
    const hasWork = () => {
      const { history, pending } = notices.snapshot();
      return !!(store.list().length || monitors.refs().length || pending.length || history.length);
    };
    const identified = { id, file: ctx.sessionManager.getSessionFile(), start: event };
    const host: ConstructorParameters<typeof Custody>[1] = {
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
        unsaved = false;
        finishing = [];
        deferred.clear();
        known = connect = undefined;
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
    };
    heartbeat = setInterval(() => guard(() => { if (current()) flush(); }), 30_000);
    heartbeat.unref();
    connect = asked => {
      const again = connect;
      try {
        ask(asked, () => {
          const next = new Custody(identified, host, asked);
          custody = next;
          try { next.start(resume, asked); } catch (error) {
            if (error instanceof CustodyUnavailable) { next.close(); custody = undefined; }
            throw error;
          }
        });
        connect = undefined;
        if (custody?.uncleared) unsaved = true;
        if (unsaved) later(); else outage = undefined;
      } catch (error) {
        // Only an unavailable database is worth another try.
        connect = error instanceof CustodyUnavailable ? again : undefined;
        if (connect) ready = false;
        throw error;
      }
    };
    triggers.listen();
    try { connect(true); } catch (error) { if (!(error instanceof CustodyUnavailable)) throw error; }
  }
  /** Synchronous requests: the asker reads the answer when emit returns. */
  function reply(fn: () => void) {
    try { fn(); } catch (error) { if (!(error instanceof CustodyUnavailable)) fault(error); }
  }
  pi.events.on("todo-monitor:transfer", raw => reply(() => {
    if (closed || !sessionId || identity?.() !== sessionId) return;
    try { settle(true); } catch (error) {
      if (error instanceof CustodyUnavailable) refuseUnavailable(raw, sessionId, error);
      throw error;
    }
    custody?.answer(raw, resume);
    if (custody?.uncleared) { unsaved = true; later(); }
  }));
  // Asked before a reload from outside: do this session's monitors and loops survive it?
  pi.events.on("todo-monitor:reload", raw => reply(() => {
    if (active(true) && current() && !monitors.unresolved().length) (raw as { out?: unknown }).out = { ok: true, keeps: true };
  }));
  pi.events.on("todo:changed", (data: unknown) => {
    const change = data as { v?: number; sessionId?: string; tasks?: unknown };
    if (change?.v !== 1 || change.sessionId !== sessionId) return;
    changedTasks = change.tasks ?? changedTasks;
    guard(() => {
      if (current()) notices.changed(changedTasks);
      changedTasks = undefined;
    }, "todo:changed");
  });
  pi.on("session_start", start);
  pi.on("turn_start", (_event, ctx) => guard(() => {
    if (!current()) return;
    options.setContext(ctx);
    local?.scheduler.pump(Date.now());
  }));
  pi.on("before_agent_start", (_event, ctx) => {
    enableUpdates(pi, !!local?.store.list().some(entry => entry.trigger.type === "dynamic"));
    guard(() => { if (current()) options.setContext(ctx); });
  });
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
    guard(() => {
      if (!current()) return;
      monitors.refresh();
      notices.reconcile();
      notices.late();
    });
    // Each flush checks the owner itself and never rejects.
    await notices.flushPendingNotifications({ ignorePendingMessages: true });
    await notices.flushPendingNotifications({ ignorePendingMessages: true });
    guard(() => {
      if (!current()) return;
      options.retire();
      local?.scheduler.pump(Date.now());
    });
  });
  /** Name the successor of a rotation. Without that its claim is refused, so
   * this keeps trying for a few seconds, in short waits that let pi draw. */
  async function bind(event: SessionShutdownEvent) {
    const end = performance.now() + BIND_FOR_MS;
    for (;;) {
      try { custody?.bind(event); return; } catch (error) {
        if (!(error instanceof CustodyUnavailable)) { fault(error); break; }
        if (performance.now() >= end) break;
      }
      await new Promise(resolve => setTimeout(resolve, 200));
    }
    options.problem("The monitor database did not answer, so the new session cannot take over the monitors, loops and wakes of this one. They are kept: reopen this session and abort its monitor transfer to get them back.");
  }
  pi.on("session_shutdown", async event => {
    if (closed) return;
    let stop = false, keep = false;
    reply(() => {
      try {
        stop = active(true);
        // A reload keeps the session: leave the state a sudden exit would, and the
        // next runtime of this session picks up the same runners and wakes.
        keep = stop && (event as { reason?: string }).reason === "reload";
        if (keep) { notices.reconcile(); checkpoint(true); }
      } catch (error) {
        // Not known to be ours, so nothing is stopped. The last saved state
        // stands, as after a sudden exit.
        keep = true;
        if (unsaved || deferred.size || monitors.list().some(monitor => monitor.status === "running")) options.problem("The monitor database did not answer at the end of this session. Its running commands were left alone; open the session again to pick them up.");
        throw error;
      }
    });
    closed = true;
    clearInterval(heartbeat);
    clearTimeout(retry);
    retry = undefined;
    local?.triggers.stop();
    try {
      await bind(event);
      if (keep) monitors.detach();
      else if (stop) {
        notices.reconcile();
        notices.clear("session_shutdown");
        options.retire();
        const history = notices.snapshot().history;
        await monitors.shutdown(jobs => {
          try {
            return custody?.save(jobs.length || history.length ? { clean: true, counter: monitors.counter, jobs, clocks: {}, debounce: {},
              notifications: { history, pending: [], signals: [] } } : undefined, true) === true;
          } catch (error) {
            // The runners keep their results; the next start reads them.
            if (error instanceof CustodyUnavailable) return false;
            throw error;
          }
        });
      } else monitors.detach();
    } finally {
      custody?.close();
      options.setContext(undefined);
    }
  });
  return { active, verify, writable, checkpoint, afterSave, guard };
}
