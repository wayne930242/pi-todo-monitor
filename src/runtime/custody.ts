import { randomUUID } from "node:crypto";
import { chmodSync, lstatSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import type { SessionShutdownEvent, SessionStartEvent } from "@earendil-works/pi-coding-agent";
import { type JobRef, privateDirectory, root, UUID } from "../jobs/files.ts";
import { readJob } from "../jobs/status.ts";
import type { LoopStoreData } from "../types.ts";
import type { NotificationSnapshot } from "./notification-runtime.ts";

export interface Work {
  clean?: boolean;
  jobs: JobRef[];
  counter: number;
  notifications: NotificationSnapshot;
  clocks: Record<string, number>;
  debounce: Record<string, number>;
}
interface Bundle extends Work { store: LoopStoreData }
interface Local {
  id: string;
  file?: string;
  start: SessionStartEvent;
}
interface Reply { ok: boolean; active?: boolean; transferId?: string; unresolved?: string[] }
interface Request {
  v: 1;
  op: "probe" | "prepare" | "abort" | "claim" | "receipt";
  mode: "rotate" | "handover";
  from: string;
  to?: string;
  transferId?: string;
  out?: Reply;
}
interface Offer {
  id: string;
  mode: Request["mode"];
  sourceFile?: string;
  to?: string;
  targetFile?: string;
  phase: "offered" | "claimed" | "aborted";
  bundle?: Bundle;
}
export const TRANSITIONS = [
  ["local", "prepare", "offered"],
  ["aborted", "prepare", "offered"],
  ["offered", "abort", "aborted"],
  ["offered", "claim", "claimed"],
] as const;
function transition(offer: Offer | undefined, op: Request["op"], fields: Omit<Offer, "phase">): Offer {
  const row = TRANSITIONS.find(([from, action]) => from === (offer?.phase ?? "local") && action === op);
  if (!row) throw new Error("Invalid monitor transfer transition");
  return { ...fields, phase: row[2] };
}

interface Host {
  snapshot(): Bundle;
  active(): boolean;
  unresolved(): string[];
  canAccept(bundle: Bundle): string | undefined;
  freeze(): void;
  install(bundle: Bundle): void;
}
const refused = (...unresolved: string[]): Reply => ({ ok: false, unresolved });
export function validSession(id: unknown): id is string {
  return typeof id === "string" && id.length <= 224 && /^[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?$/.test(id);
}

/** SQLite serializes claim vs abort and fences callbacks from displaced Pi
 * runtimes. Only a durable install intent crosses the JSON store boundary. */
export class Custody {
  private readonly local: Local;
  private readonly db: DatabaseSync;
  private readonly lease = randomUUID();
  private closed = false;
  private frozen = true;
  private changing = false;
  private readonly host: Host;
  constructor(local: Local, host: Host) {
    this.local = local;
    this.host = host;
    if (!validSession(local.id)) throw new Error("Invalid Pi session identity");
    privateDirectory(root, true);
    const path = join(root, "custody.sqlite");
    const stat = lstatSync(path, { throwIfNoEntry: false });
    if (stat && (!stat.isFile() || stat.nlink !== 1)) throw new Error("Invalid monitor custody file");
    this.db = new DatabaseSync(path);
    chmodSync(path, 0o600);
    this.db.exec(`PRAGMA busy_timeout=3000; PRAGMA synchronous=FULL;
      CREATE TABLE IF NOT EXISTS owners (id TEXT PRIMARY KEY, file TEXT, lease TEXT, work TEXT, installing TEXT);
      CREATE TABLE IF NOT EXISTS offers (source TEXT PRIMARY KEY, offer TEXT NOT NULL);`);
    const result = this.db.prepare(`INSERT INTO owners(id, file, lease) VALUES (?, ?, ?)
      ON CONFLICT(id) DO UPDATE SET lease=excluded.lease WHERE file IS excluded.file`).run(local.id, local.file ?? null, this.lease);
    if (!result.changes) { this.close(); throw new Error("Session identity belongs to another Pi file"); }
  }

  private offer(source = this.local.id): Offer | undefined {
    const row = this.db.prepare("SELECT offer FROM offers WHERE source=?").get(source);
    if (!row) return;
    const offer = JSON.parse(String(row.offer)) as Offer;
    if (!UUID.test(offer.id) || !["offered", "claimed", "aborted"].includes(offer.phase)) throw new Error("Invalid custody record");
    return offer;
  }
  private put(source: string, offer: Offer) {
    this.db.prepare("INSERT OR REPLACE INTO offers VALUES (?, ?)").run(source, JSON.stringify(offer));
  }
  private current() {
    return !this.closed && !!this.db.prepare("SELECT 1 FROM owners WHERE id=? AND lease=?").get(this.local.id, this.lease);
  }
  active() { return !this.frozen && this.current(); }
  private atomic<T>(fn: () => T) {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      if (!this.current()) throw new Error("Stale monitor runtime");
      const result = fn();
      this.db.exec("COMMIT");
      return result;
    } catch (error) { this.db.exec("ROLLBACK"); throw error; }
  }
  save(work?: Work) {
    if (this.frozen || this.closed) return;
    const result = this.db.prepare("UPDATE owners SET work=? WHERE id=? AND lease=?").run(work ? JSON.stringify(work) : null, this.local.id, this.lease);
    if (!result.changes) throw new Error("Stale monitor runtime");
  }
  /** A crash between committing the claim and installing the loop file leaves
   * the same immutable intent here. Never consume it twice after activation. */
  start(resume: (work?: Work) => void) {
    const offer = this.offer();
    if (offer && offer.phase !== "aborted") { this.host.freeze(); return; }
    const row = this.db.prepare("SELECT installing, work FROM owners WHERE id=? AND lease=?").get(this.local.id, this.lease);
    if (!row) throw new Error("Stale monitor runtime");
    if (row.installing) this.host.install(JSON.parse(String(row.installing)) as Bundle);
    this.frozen = false;
    try {
      resume(row.work ? JSON.parse(String(row.work)) as Work : undefined);
      if (row.installing) {
        const result = this.db.prepare("UPDATE owners SET installing=NULL WHERE id=? AND lease=?").run(this.local.id, this.lease);
        if (!result.changes) throw new Error("Stale monitor runtime");
      }
    } catch (error) {
      this.frozen = true;
      throw error;
    }
  }
  private stage(bundle: Bundle) {
    const { jobs, counter, notifications, clocks, debounce } = bundle;
    this.db.prepare("UPDATE owners SET installing=?, work=? WHERE id=? AND lease=?").run(
      JSON.stringify(bundle), JSON.stringify({ jobs, counter, notifications, clocks, debounce }), this.local.id, this.lease);
  }
  private addressMatches(q: Request, offer: Offer) {
    if (q.mode !== offer.mode || q.to !== this.local.id || (q.transferId !== undefined && q.transferId !== offer.id)) return false;
    if (offer.mode === "handover") return offer.to === this.local.id;
    return q.transferId === offer.id && !!offer.sourceFile && !!offer.targetFile && offer.targetFile === this.local.file &&
      (offer.phase === "claimed" || (this.local.start.reason === "new" && this.local.start.previousSessionFile === offer.sourceFile));
  }
  private apply(q: Request): Reply {
    const offer = this.offer(q.from);
    const pending = offer && offer.phase !== "aborted";
    const mismatch = refused("No matching monitor custody record; verify the source, destination and transfer id");
    if (q.op === "claim") {
      if (!offer && !q.transferId && q.mode === "handover") return { ok: true };
      if (!offer || !pending || !this.addressMatches(q, offer)) return mismatch;
      if (offer.phase === "claimed") return { ok: true, transferId: offer.id };
      if (!this.active() || !offer.bundle) return mismatch;
      const reason = this.host.canAccept(offer.bundle);
      if (reason) return refused(reason);
      // Verify identity even during recovery. If a runner died after prepare,
      // only the new owner can observe its heartbeat and settle the loss.
      for (const job of offer.bundle.jobs) readJob(job);
      this.stage(offer.bundle);
      this.put(q.from, transition(offer, "claim", { ...offer, to: q.to, bundle: undefined }));
      return { ok: true, transferId: offer.id };
    }
    if (q.op === "receipt") {
      if (!q.to || offer?.phase !== "claimed" || offer.to !== q.to || offer.mode !== q.mode || offer.id !== q.transferId) return mismatch;
      if (!this.db.prepare("SELECT 1 FROM owners WHERE id=? AND installing IS NULL").get(q.to)) return refused("Successor must finish installing monitor custody");
      return { ok: true, transferId: offer.id };
    }
    if (q.op === "abort") {
      if (!offer || offer.id !== q.transferId || offer.mode !== q.mode || (q.to && q.to !== offer.to) || offer.phase === "claimed") return mismatch;
      if (offer.phase === "aborted") return { ok: true, transferId: offer.id };
      if (!offer.bundle) return mismatch;
      this.stage(offer.bundle);
      this.put(q.from, transition(offer, "abort", { ...offer, bundle: undefined }));
      return { ok: true, transferId: offer.id };
    }
    if ((q.op !== "probe" && q.op !== "prepare") || q.transferId !== undefined) return mismatch;
    if (pending) {
      if (q.mode !== offer.mode || (q.op === "prepare" && q.to !== offer.to)) return mismatch;
      return { ok: true, active: true, transferId: offer.id };
    }
    if (!this.active()) return refused("Monitor recovery is incomplete; reopen the session");
    const issues = this.host.unresolved();
    if (issues.length) return refused(...issues);
    if (q.op === "probe" || !this.host.active()) return { ok: true, active: this.host.active() };
    if (q.mode === "handover" ? !q.to : q.to || !this.local.file) return mismatch;
    const id = randomUUID();
    this.put(q.from, transition(offer, "prepare", { id, mode: q.mode, to: q.to, sourceFile: this.local.file, bundle: this.host.snapshot() }));
    this.db.prepare("UPDATE owners SET work=NULL WHERE id=?").run(q.from);
    return { ok: true, active: true, transferId: id };
  }
  answer(raw: unknown, resume: (work?: Work) => void) {
    const q = raw as Request;
    if (q?.v !== 1 || q.out !== undefined || !this.current()) return;
    if ((q.op === "claim" ? q.to : q.from) !== this.local.id) return;
    if (this.changing || !validSession(q.from) || (q.to !== undefined && !validSession(q.to)) || q.to === q.from ||
      (q.mode !== "handover" && q.mode !== "rotate") || (q.transferId !== undefined && (typeof q.transferId !== "string" || !UUID.test(q.transferId)))) {
      q.out = refused("Invalid or concurrent monitor transfer request"); return;
    }
    this.changing = true;
    try {
      const result = this.atomic(() => this.apply(q));
      if (result.ok && result.transferId) {
        if (q.op === "prepare" && !this.frozen) {
          this.frozen = true;
          this.host.freeze();
        } else if ((q.op === "claim" || q.op === "abort") && this.db.prepare("SELECT 1 FROM owners WHERE id=? AND installing IS NOT NULL").get(this.local.id)) {
          this.frozen = true;
          this.start(resume);
        }
      }
      q.out = result;
    } catch {
      q.out = refused("Cannot verify monitor custody. Check local storage and retry the same transfer; do not replay commands");
    } finally { this.changing = false; }
  }
  bind(event: SessionShutdownEvent) {
    if (!this.current() || !this.frozen || event.reason !== "new" || !event.targetSessionFile) return;
    this.atomic(() => {
      const offer = this.offer();
      if (offer?.mode === "rotate" && offer.phase === "offered" && !offer.targetFile) {
        this.put(this.local.id, { ...offer, targetFile: event.targetSessionFile });
      }
    });
  }
  close() {
    if (this.closed) return;
    this.closed = true;
    this.db.close();
  }
}
