import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { MAX_LOOP_EXPIRY_MS } from "../loop-reducer.ts";

interface LedgerWait { uid: string; id: number; waitsOn?: string }
interface Wait extends LedgerWait { waitsOn: string }
export interface SourceWait extends Wait { from: string }

function ledger(pi: ExtensionAPI, sessionId: string): Wait[] {
  const req: { v: 1; out?: { sessionId: string; waits: LedgerWait[] } } = { v: 1 };
  pi.events.emit("todo:waits", req);
  if (req.out?.sessionId !== sessionId || !Array.isArray(req.out.waits)) return [];
  // An until-only row still establishes local ownership of its UID.
  return req.out.waits.flatMap(row => {
    if (!row || typeof row.uid !== "string" || !row.uid.trim() || !Number.isSafeInteger(row.id) || row.id < 1) return [];
    return [{ uid: row.uid, id: row.id, waitsOn: typeof row.waitsOn === "string" ? row.waitsOn.trim() : "" }];
  });
}

export interface Completion {
  waitId: string;
  loopId: string;
  at: number;
  readOnly?: boolean;
  monitorId?: string;
  summary: string;
  notified: string[];
}

/** Source references can annotate a real fire, never authorize a wake. The
 * successor's ledger owns each UID as soon as the todo appears there. */
export class TodoWaits {
  private history = new Map<string, Completion>();
  private sources = new Map<string, SourceWait>();
  private sessionId?: string;
  private local = new Set<string>();
  restore(history: Completion[], sessionId: string | undefined, sources: SourceWait[] = []) {
    this.history = new Map(history.map(item => [item.waitId, item]));
    if (this.sessionId !== sessionId) this.local.clear();
    this.sessionId = sessionId;
    // An abort restores the same bundle on the source. Its own references
    // cannot override waits that were cleared while the offer was pending.
    this.sources = new Map(sources.filter(row => row.from !== sessionId && !this.local.has(row.uid)).map(row => [row.uid, row]));
  }
  changed(pi: ExtensionAPI, tasks: unknown) {
    // todo:changed includes completed tasks and tombstones, unlike todo:waits.
    // The target may have imported and cleared a wait before claiming custody.
    if (Array.isArray(tasks)) {
      this.local.clear();
      for (const task of tasks) if (typeof task?.uid === "string") this.local.add(task.uid);
    }
    if (!this.sources.size || !this.sessionId) return false;
    const before = this.sources.size;
    for (const uid of this.sources.keys()) if (this.local.has(uid)) this.sources.delete(uid);
    for (const row of ledger(pi, this.sessionId)) this.sources.delete(row.uid);
    return this.sources.size !== before;
  }
  checkpoint(pi: ExtensionAPI, open: Set<string>, from?: string) {
    for (const [uid, row] of this.sources) if (!open.has(row.waitsOn)) this.sources.delete(uid);
    const refs = new Map(this.sources);
    if (open.size && from && from === this.sessionId) {
      for (const { uid, id, waitsOn } of ledger(pi, from)) {
        refs.delete(uid);
        if (/^t_[a-z2-7]{10}$/.test(uid) && open.has(waitsOn)) refs.set(uid, { from, uid, id, waitsOn });
      }
    }
    return [...refs.values()];
  }
  fromSource(uid: string) { return this.sources.has(uid); }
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
  matches(pi: ExtensionAPI, sessionId: string | undefined, tokens: Set<string>, fired?: Set<string>) {
    if (!sessionId || sessionId !== this.sessionId || !tokens.size) return [];
    const rows = ledger(pi, sessionId);
    for (const row of rows) this.sources.delete(row.uid);
    if (fired?.size) for (const row of this.sources.values()) if (fired.has(row.waitsOn)) rows.push(row);
    const seen = new Set<string>();
    return rows.flatMap(({ uid, id, waitsOn }) => {
      const record = this.history.get(waitsOn);
      if (!tokens.has(waitsOn) || !record || seen.has(uid) || record.notified.includes(uid)) return [];
      seen.add(uid);
      return [{ waitsOn, uid, id }];
    });
  }
  acknowledge(rows: Wait[], pendingFires: Set<string>) {
    for (const row of rows) {
      const item = this.history.get(row.waitsOn);
      // If the loop fired again before Pi appended this receipt, history
      // already describes the newer fire. Never mark its audience notified.
      if (item?.waitId.startsWith("loop:") && pendingFires.has(item.waitId)) continue;
      if (item && !item.notified.includes(row.uid)) item.notified.push(row.uid);
    }
  }
}
