import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { atMaxFires } from "./loop-reducer.ts";
import type { Guard } from "./runtime/session-runtime.ts";
import type { CronScheduler } from "./scheduler.ts";
import type { LoopStore } from "./store.ts";
import type { LoopEntry, LoopFireOrigin } from "./types.ts";

export class TriggerSystem {
  private eventSubscriptions = new Map<string, Map<string, () => void>>();
  private hybridTimers = new Map<string, NodeJS.Timeout>();
  private lastFireTime = new Map<string, number>();
  private pending = new Map<string, number>();

  constructor(
    private pi: ExtensionAPI,
    private scheduler: CronScheduler,
    private store: LoopStore,
    private onFire: (entry: LoopEntry, origin: LoopFireOrigin, event?: unknown) => void,
    private guard: Guard,
    private active: () => boolean,
    /** Also proves that the wake can be saved, before anything is used up. */
    private mayFire: () => boolean,
    private afterSave: (fn: () => void) => void,
  ) {}

  snapshot() { return Object.fromEntries(this.pending); }

  /** Hear events before the database is open; the guard keeps them until it is.
   * A loop that start() then finds retired drops its event. */
  listen(): void {
    for (const entry of this.store.list()) {
      if (entry.status !== "active" || entry.monitorWaitId) continue;
      if (entry.trigger.type !== "event" && entry.trigger.type !== "hybrid") continue;
      const event = entry.trigger.type === "hybrid" ? entry.trigger.event : entry.trigger;
      this.subscribeEvent(entry, event.source, event.filter);
    }
  }

  start(clocks?: Record<string, number>, debounce?: Record<string, number>): void {
    this.scheduler.start(clocks);
    for (const entry of this.store.list()) {
      if (entry.status !== "active") continue;
      const due = debounce?.[entry.id];
      if (entry.trigger.type === "hybrid" && due !== undefined) {
        this.lastFireTime.set(entry.id, due - entry.trigger.debounceMs);
        this.scheduleHybrid(entry, due);
      }
    }
    this.listen();
  }

  stop(): void {
    this.scheduler.stop();
    for (const [_source, subs] of this.eventSubscriptions) {
      for (const unsub of subs.values()) unsub();
    }
    this.eventSubscriptions.clear();
    for (const timer of this.hybridTimers.values()) clearTimeout(timer);
    this.hybridTimers.clear();
    this.pending.clear();
    this.lastFireTime.clear();
  }

  add(entry: LoopEntry): void {
    this.scheduler.add(entry);
    if ((entry.trigger.type === "event" || entry.trigger.type === "hybrid") && !entry.monitorWaitId) {
      const ev = entry.trigger.type === "hybrid" ? entry.trigger.event : entry.trigger;
      this.subscribeEvent(entry, ev.source, ev.filter);
    }
  }

  remove(id: string): void {
    this.scheduler.remove(id);
    for (const [source, subs] of this.eventSubscriptions) {
      const unsub = subs.get(id);
      if (unsub) { unsub(); subs.delete(id); }
      if (subs.size === 0) this.eventSubscriptions.delete(source);
    }
    const timer = this.hybridTimers.get(id);
    if (timer) { clearTimeout(timer); this.hybridTimers.delete(id); }
    this.lastFireTime.delete(id);
    this.pending.delete(id);
  }

  private subscribeEvent(entry: LoopEntry, source: string, filter?: string): void {
    if (!this.eventSubscriptions.has(source)) {
      this.eventSubscriptions.set(source, new Map());
    }
    const subs = this.eventSubscriptions.get(source)!;
    if (subs.has(entry.id)) return;

    const unsub = this.pi.events.on(source, (data: unknown) => {
      if (entry.trigger.type !== "hybrid" && !this.matchesFilter(data, filter)) return;
      // The event will not come again, so it is kept until the database answers.
      this.guard(() => {
        if (entry.trigger.type === "hybrid") this.handleHybridFire(entry);
        else this.fireLoop(entry, data);
      }, `loop:${entry.id}`);
    });

    subs.set(entry.id, unsub);
  }

  private handleHybridFire(entry: LoopEntry): void {
    if (!this.active()) return;
    const now = Date.now();
    const last = this.lastFireTime.get(entry.id) ?? 0;
    const debounceMs = entry.trigger.type === "hybrid" ? entry.trigger.debounceMs : 0;

    if (now - last < debounceMs) {
      const existing = this.hybridTimers.get(entry.id);
      if (existing) clearTimeout(existing);
    }

    const remaining = debounceMs - (now - last);
    if (remaining <= 0) {
      // Also ends a debounce whose own timer came during an outage.
      clearTimeout(this.hybridTimers.get(entry.id));
      this.hybridTimers.delete(entry.id);
      this.pending.delete(entry.id);
      this.fireLoop(entry);
      return;
    }

    this.scheduleHybrid(entry, now + remaining);
  }

  private scheduleHybrid(entry: LoopEntry, due: number) {
    this.pending.set(entry.id, due);
    const timer = setTimeout(() => this.guard(() => {
      if (!this.mayFire() || !this.pending.has(entry.id)) return;
      this.hybridTimers.delete(entry.id);
      this.pending.delete(entry.id);
      this.fireLoop(entry);
    }, `loop:${entry.id}`), Math.max(0, due - Date.now()));
    timer.unref();

    this.hybridTimers.set(entry.id, timer);
  }

  private retire(entry: LoopEntry): void {
    this.remove(entry.id);
    this.afterSave(() => { this.store.delete(entry.id); });
  }

  private fireLoop(entry: LoopEntry, event?: unknown): void {
    if (!this.mayFire()) return;
    const current = this.store.get(entry.id);
    if (current?.status !== "active") {
      this.remove(entry.id);
      return;
    }

    const now = Date.now();
    if (now >= current.expiresAt) {
      if (this.scheduler.expire(current, now)) this.remove(current.id);
      return;
    }

    this.lastFireTime.set(current.id, now);
    this.onFire(current, "event", event);

    const fresh = this.store.get(entry.id);
    if (!fresh) {
      this.remove(entry.id);
      return;
    }

    if (fresh.recurring && atMaxFires(fresh)) {
      if (fresh.readOnly) this.remove(fresh.id);
      else this.retire(fresh);
      return;
    }

    if (!fresh.recurring) {
      if (fresh.readOnly) this.remove(fresh.id);
      else this.retire(fresh);
    }
  }

  private matchesFilter(data: unknown, filter?: string): boolean {
    if (!filter) return true;

    if (filter.startsWith("regex:")) {
      try {
        const regex = new RegExp(filter.slice(6));
        return regex.test(JSON.stringify(data));
      } catch {
        return false;
      }
    }

    try {
      const parsed = JSON.parse(filter);
      for (const [key, value] of Object.entries(parsed)) {
        const dataValue = (data as Record<string, unknown> | undefined)?.[key];
        if (dataValue === undefined) return false;
        if (typeof value === "object" && typeof dataValue === "object") {
          if (JSON.stringify(value) !== JSON.stringify(dataValue)) return false;
        } else if (String(dataValue) !== String(value)) {
          return false;
        }
      }
      return true;
    } catch {
      return true;
    }
  }
}
