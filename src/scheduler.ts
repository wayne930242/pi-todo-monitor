import { computeJitter, cronToNextFire } from "./loop-parse.ts";
import type { LoopStore } from "./store.ts";
import type { LoopEntry, LoopExpiryDisposition, LoopFireOrigin } from "./types.ts";

function computeNextFire(entry: LoopEntry): Date {
  if (entry.trigger.type === "cron" || entry.trigger.type === "hybrid") {
    return cronToNextFire(entry.trigger.type === "hybrid" ? entry.trigger.cron : entry.trigger.schedule);
  }
  if (entry.trigger.type === "dynamic") {
    return new Date(entry.dynamic?.nextWakeAt ?? Date.now());
  }
  return new Date(Date.now() + 60000);
}

export class CronScheduler {
  private fireTimes = new Map<string, number>();
  private expiryTimes = new Map<string, number>();

  constructor(
    private store: LoopStore,
    private onFire: (entry: LoopEntry, origin: LoopFireOrigin, dueAt?: number) => void,
    private onExpired?: (entry: LoopEntry, disposition: LoopExpiryDisposition) => void,
    private active: () => boolean = () => true,
    /** Also proves that the wake can be saved; asked only when one is due. */
    private mayFire: () => boolean = active,
    private afterSave: (fn: () => void) => void = fn => fn(),
  ) {}

  snapshot() { return Object.fromEntries(this.fireTimes); }

  start(clocks?: Record<string, number>): void {
    for (const storedEntry of this.store.list()) {
      let entry = storedEntry;
      if (entry.status !== "active") continue;
      if (entry.trigger.type === "event") {
        this.expiryTimes.set(entry.id, entry.expiresAt);
        continue;
      }
      if (!clocks && entry.trigger.type === "dynamic" && entry.dynamic?.awaitingUpdate && !this.fireTimes.has(entry.id)) {
        entry = this.store.updateDynamic(entry.id, {
          dynamic: {
            awaitingUpdate: false,
            nextWakeAt: undefined,
            lastUpdatedAt: Date.now(),
          },
        }) ?? entry;
      }
      const original = clocks?.[entry.id];
      if (original !== undefined && original < entry.expiresAt) this.fireTimes.set(entry.id, original);
      else this.armTimer(entry);
    }
  }

  stop(): void {
    this.fireTimes.clear();
    this.expiryTimes.clear();
  }

  add(entry: LoopEntry): void {
    if (entry.trigger.type === "event") {
      this.expiryTimes.set(entry.id, entry.expiresAt);
      return;
    }
    this.armTimer(entry);
  }

  expire(entry: LoopEntry, now = Date.now()): boolean {
    const current = this.store.get(entry.id);
    if (current?.status !== "active") return true;
    if (now < current.expiresAt) return false;
    return this.retireExpired(current, now);
  }

  remove(id: string): void {
    this.fireTimes.delete(id);
    this.expiryTimes.delete(id);
  }

  nextFire(id: string): number | undefined {
    return this.fireTimes.get(id);
  }

  private retire(entry: LoopEntry): void {
    this.remove(entry.id);
    this.afterSave(() => { this.store.delete(entry.id); });
  }

  private retireExpired(entry: LoopEntry, now = Date.now()): boolean {
    if (!this.mayFire()) return false;
    const record = this.store.expireEntry(entry.id, now);
    if (!record) {
      const current = this.store.get(entry.id);
      if (current?.status === "active") {
        this.expiryTimes.set(entry.id, current.expiresAt);
        return false;
      }
      this.remove(entry.id);
      return true;
    }
    this.remove(entry.id);
    this.onExpired?.(record.entry, record.disposition);
    return true;
  }

  private armTimer(entry: LoopEntry): void {
    const nextFire = computeNextFire(entry);
    let jitter = 0;
    if (entry.trigger.type === "cron" || entry.trigger.type === "hybrid") {
      const scheduleExpr = entry.trigger.type === "hybrid" ? entry.trigger.cron : entry.trigger.schedule;
      const minuteField = scheduleExpr.trim().split(/\s+/)[0] ?? "";
      const minuteStep = minuteField.startsWith("*/") ? parseInt(minuteField.slice(2), 10) || 30 : 30;
      jitter = computeJitter(entry.id, entry.recurring, minuteStep);
    }
    const fireTime = nextFire.getTime() + jitter;

    if (fireTime >= entry.expiresAt) {
      this.fireTimes.delete(entry.id);
      this.expiryTimes.set(entry.id, entry.expiresAt);
      return;
    }

    this.expiryTimes.delete(entry.id);
    this.fireTimes.set(entry.id, fireTime);
  }

  pump(now: number, filter?: (entry: LoopEntry) => boolean): void {
    if (!this.active()) return;
    for (const [id, expiryTime] of this.expiryTimes) {
      if (now < expiryTime) continue;
      const entry = this.store.get(id);
      if (entry?.status !== "active") {
        this.remove(id);
        continue;
      }
      if (now < entry.expiresAt) {
        this.expiryTimes.set(id, entry.expiresAt);
        continue;
      }
      this.expire(entry, now);
    }

    for (const [id, fireTime] of this.fireTimes) {
      if (now < fireTime) continue;

      const entry = this.store.get(id);
      if (entry?.status !== "active") {
        this.fireTimes.delete(id);
        continue;
      }

      // Expiry takes precedence over awaiting/filter skips so an expired
      // controller still retires and emits its expiry receipt.
      if (now >= entry.expiresAt) {
        this.retireExpired(entry, now);
        continue;
      }

      if (entry.trigger.type === "dynamic" && entry.dynamic?.awaitingUpdate) continue;

      if (filter && !filter(entry)) continue;
      // A one-shot is removed below: only after proof that it is ours to fire.
      if (!this.mayFire()) return;

      // An idle-only loop uses a timer for polling, not a scheduled deadline.
      const idleOnly = entry.trigger.type === "dynamic" && entry.dynamic?.nextWakeAt === undefined;
      this.onFire(entry, "scheduler", idleOnly ? undefined : fireTime);

      const fresh = this.store.get(id);
      if (!fresh) {
        this.fireTimes.delete(id);
        continue;
      }

      if (!fresh.recurring) {
        if (fresh.readOnly) this.fireTimes.delete(id);
        else this.retire(fresh);
        continue;
      }

      if (fresh.maxFires && (fresh.fireCount ?? 0) >= fresh.maxFires) {
        if (fresh.readOnly) this.fireTimes.delete(id);
        else this.retire(fresh);
        continue;
      }


      this.armTimer(fresh);
    }
  }
}
