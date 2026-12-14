import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { MAX_LOOP_EXPIRY_MS } from "../loop-reducer.ts";

interface Wait { uid: string; id: number; waitsOn: string }
export interface Completion {
  waitId: string;
  loopId: string;
  at: number;
  readOnly?: boolean;
  monitorId?: string;
  summary: string;
  notified: string[];
}

/** The ledger keeps the wait. We keep only delivery evidence, never a copy of
 * its list. Requery at delivery: import/move may renumber a todo in between. */
export class TodoWaits {
  private history = new Map<string, Completion>();
  restore(history: Completion[]) {
    this.history = new Map(history.map(item => [item.waitId, item]));
  }
  snapshot() {
    const oldest = Date.now() - MAX_LOOP_EXPIRY_MS;
    for (const item of this.history.values()) if (item.at < oldest) this.history.delete(item.waitId);
    return [...this.history.values()];
  }
  remember(event: Omit<Completion, "notified">) {
    const previous = this.history.get(event.waitId);
    // A new loop fire has its own audience, even if the same todo is still
    // waiting. An identical monitor completion is never a new occurrence.
    this.history.set(event.waitId, { ...event, notified: event.waitId.startsWith("loop:") ? [] : previous?.notified ?? [] });
  }
  forget(match: (event: Completion) => boolean) {
    for (const item of this.history.values()) if (match(item)) this.history.delete(item.waitId);
  }
  matches(pi: ExtensionAPI, sessionId: string | undefined, tokens: Set<string>) {
    if (!sessionId || !tokens.size) return [];
    const req: { v: 1; out?: { sessionId: string; waits: Wait[] } } = { v: 1 };
    pi.events.emit("todo:waits", req);
    if (req.out?.sessionId !== sessionId || !Array.isArray(req.out.waits)) return [];
    const seen = new Set<string>();
    return req.out.waits.flatMap(row => {
      if (!row || typeof row.uid !== "string" || !row.uid.trim() || seen.has(row.uid) || !Number.isSafeInteger(row.id) || row.id < 1 || typeof row.waitsOn !== "string") return [];
      const waitsOn = row.waitsOn.trim();
      const record = this.history.get(waitsOn);
      if (!tokens.has(waitsOn) || !record || record.notified.includes(row.uid)) return [];
      seen.add(row.uid);
      return [{ waitsOn, uid: row.uid, id: row.id }];
    });
  }
  acknowledge(rows: Wait[]) {
    for (const row of rows) {
      const item = this.history.get(row.waitsOn);
      if (item && !item.notified.includes(row.uid)) item.notified.push(row.uid);
    }
  }
}
