import { randomUUID } from "node:crypto";
import { chmodSync, lstatSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import type { SessionShutdownEvent, SessionStartEvent } from "@earendil-works/pi-coding-agent";
import { type JobRef, privateDirectory, root, UUID } from "../jobs/files.ts";
import { readJob } from "../jobs/status.ts";
import type { LoopStoreData } from "../types.ts";
import type { NotificationSnapshot } from "./notification-runtime.ts";
import { isAlive, type PiProcess, thisProcess } from "./pi-process.ts";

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
/** SQLite could not answer, for whatever reason: ownership is not known now.
 * It is never read as "not ours", and never as "ours". */
export class CustodyUnavailable extends Error {
  /** SQLITE_CORRUPT or SQLITE_NOTADB: waiting does not help. */
  readonly damaged: boolean;
  constructor(cause?: unknown) {
    const code = (cause as { errcode?: number } | undefined)?.errcode ?? 0;
    const damaged = [11, 26].includes(code & 0xff);
    super(damaged
      ? `The monitor database is damaged: ${join(root, "custody.sqlite")}. Nothing was started or changed. Close every pi session, move that file and its -wal and -shm files away, and start pi again; it makes a new one.`
      : "The monitor database is busy or cannot be used right now. Nothing was started or changed; try again in a moment.", { cause });
    this.name = "CustodyUnavailable";
    this.damaged = damaged;
  }
}
/** Another living pi has this session. It keeps the monitors and loops. */
export class CustodyHeld extends Error {
  /** Unset for a pi with a version that did not record it. */
  readonly pid?: number;
  constructor(pid: number | undefined, displaced: boolean) {
    const other = pid === undefined ? "another pi with an older pi-todo-monitor" : `another pi (process ${pid})`;
    const back = pid === undefined
      ? "They come back when that pi quits; if it was killed instead, run /reload here."
      : displaced ? "They come back when that pi has ended." : "This pi takes over by itself when that one has ended.";
    super(displaced
      ? `This session was opened in ${other}, which now has its monitors and loops. ${back}`
      : `This session is already open in ${other}, which keeps its monitors and loops. Nothing was started, stopped or changed here. ${back}`);
    this.name = "CustodyHeld";
    this.pid = pid;
  }
}
interface Owner { file: string | null; lease: string | null; work: string | null }
/** A lease names its process. Versions up to 0.5.0 wrote a bare UUID. */
function holderOf(lease: string): PiProcess | undefined {
  if (!lease.startsWith("{")) return;
  const { pid, started } = JSON.parse(lease) as PiProcess;
  return { pid, started };
}
/** Throws when the session belongs to another runtime that still lives.
 *
 * An old lease without a process says nothing about its pi, and stays in the
 * record after a quit. A pi that starts takes it over, as every version did. A
 * pi that lost the session to it knows more: that lease is newer than its own,
 * so its pi lives until a quit has emptied the work. */
function refuseHeld(owner: Owner | undefined, displaced: boolean) {
  if (!owner?.lease) return;
  const holder = holderOf(owner.lease);
  if (!holder) {
    if (displaced && owner.work && !(JSON.parse(owner.work) as Work).clean) throw new CustodyHeld(undefined, true);
  } else if (holder.pid === process.pid ? displaced : isAlive(holder)) throw new CustodyHeld(holder.pid, displaced);
}
// Pi cannot draw or read keys during the wait, so only a caller that asked
// for an answer waits long. A tick gives up and comes back.
const TICK_WAIT_MS = 100;
const ASKED_WAIT_MS = 3000;

const refused = (...unresolved: string[]): Reply => ({ ok: false, unresolved });
export function validSession(id: unknown): id is string {
  return typeof id === "string" && id.length <= 224 && /^[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?$/.test(id);
}

/** Reply for a request to this session that this runtime cannot decide now. */
export function refuseTransfer(raw: unknown, id: string, { message }: CustodyUnavailable | CustodyHeld) {
  const q = raw as Request;
  if (addressed(q, id)) q.out = refused(message);
}
function addressed(q: Request, id: string) {
  return q?.v === 1 && q.out === undefined && (q.op === "claim" ? q.to : q.from) === id;
}

/** Older SQLite can corrupt a WAL file while it resets the log. Fixed in 3.51.3
 * and in the branches 3.50.7 and 3.44.6: "The WAL-Reset Bug", https://sqlite.org/wal.html */
export function walIsSafe(version: string) {
  const [major = 0, minor = 0, patch = 0] = version.split(".").map(Number);
  if (major !== 3) return major > 3;
  return minor > 51 || (minor === 51 && patch >= 3) || (minor === 50 && patch >= 7) || (minor === 44 && patch >= 6);
}

/** SQLite serializes claim vs abort and fences callbacks from displaced Pi
 * runtimes. Only a durable install intent crosses the JSON store boundary. */
export class Custody {
  private readonly local: Local;
  private readonly db: DatabaseSync;
  private readonly lease: string;
  private closed = false;
  private frozen = true;
  private changing = false;
  /** The installed bundle is active, but its intent is not cleared yet. */
  uncleared = false;
  private waits?: number;
  private readonly host: Host;
  /** `displaced`: this runtime had the session until another one took it. */
  constructor(local: Local, host: Host, asked: boolean, displaced = false) {
    this.local = local;
    this.host = host;
    this.lease = JSON.stringify({ id: randomUUID(), ...thisProcess() });
    if (!validSession(local.id)) throw new Error("Invalid Pi session identity");
    privateDirectory(root, true);
    const path = join(root, "custody.sqlite");
    const stat = lstatSync(path, { throwIfNoEntry: false });
    if (stat && (!stat.isFile() || stat.nlink !== 1)) throw new Error("Invalid monitor custody file");
    try { this.db = new DatabaseSync(path); } catch (error) { throw new CustodyUnavailable(error); }
    try {
      chmodSync(path, 0o600);
      this.useWal(path);
      this.sql(asked, () => {
        this.db.exec(`PRAGMA synchronous=FULL;
          CREATE TABLE IF NOT EXISTS owners (id TEXT PRIMARY KEY, file TEXT, lease TEXT, work TEXT, installing TEXT);
          CREATE TABLE IF NOT EXISTS offers (source TEXT PRIMARY KEY, offer TEXT NOT NULL);`);
      });
      // Asking the system about a process takes a moment, and every session
      // writes to this file: look first, then lock and take what was looked at.
      for (;;) {
        const seen = this.sql(asked, () => this.owner());
        if (seen && seen.file !== (local.file ?? null)) throw new Error("Session identity belongs to another Pi file");
        refuseHeld(seen, displaced);
        if (this.sql(asked, () => this.take(seen))) break;
      }
    } catch (error) { this.close(); throw error; }
  }
  private owner() {
    return this.db.prepare("SELECT file, lease, work FROM owners WHERE id=?").get(this.local.id) as Owner | undefined;
  }
  /** False when the record is no longer the one that was judged. */
  private take(seen: Owner | undefined) {
    return this.immediate(() => {
      const now = this.owner();
      if (now?.file !== seen?.file || now?.lease !== seen?.lease || now?.work !== seen?.work) return false;
      this.db.prepare("INSERT INTO owners(id, file, lease) VALUES (?, ?, ?) ON CONFLICT(id) DO UPDATE SET lease=excluded.lease")
        .run(this.local.id, this.local.file ?? null, this.lease);
      return true;
    });
  }

  /** Readers and a writer do not block each other in WAL. The mode belongs to
   * the file, so runtimes already connected follow. A busy file keeps its old
   * journal, which is correct too; the next start tries again. */
  private useWal(path: string) {
    try {
      this.sql(false, () => {
        const version = this.db.prepare("SELECT sqlite_version() AS version").get()?.version;
        if (walIsSafe(String(version))) this.db.prepare("PRAGMA journal_mode=WAL").get();
      });
    } catch (error) { if (!(error instanceof CustodyUnavailable)) throw error; }
    for (const suffix of ["-wal", "-shm"]) {
      try { chmodSync(path + suffix, 0o600); }
      catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; }
    }
  }
  /** Every statement outside a transfer runs here and fails as "not known". */
  private sql<T>(asked: boolean, fn: () => T): T {
    try {
      this.patience(asked);
      return fn();
    } catch (error) {
      if ((error as NodeJS.ErrnoException)?.code === "ERR_SQLITE_ERROR") throw new CustodyUnavailable(error);
      throw error;
    }
  }
  private patience(asked: boolean) {
    const ms = asked ? ASKED_WAIT_MS : TICK_WAIT_MS;
    if (this.waits === ms) return;
    this.db.exec(`PRAGMA busy_timeout=${ms}`);
    this.waits = ms;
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
  active(asked = false) { return !this.frozen && this.sql(asked, () => this.current()); }
  private atomic<T>(fn: () => T) {
    return this.immediate(() => {
      if (!this.current()) throw new Error("Stale monitor runtime");
      return fn();
    });
  }
  private immediate<T>(fn: () => T) {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const result = fn();
      this.db.exec("COMMIT");
      return result;
    } catch (error) {
      if (this.db.isTransaction) this.db.exec("ROLLBACK");
      throw error;
    }
  }
  /** False when another runtime owns the session; the write then did nothing. */
  save(work: Work | undefined, asked: boolean): boolean {
    if (this.frozen || this.closed) return false;
    const { changes } = this.sql(asked, () => this.db.prepare("UPDATE owners SET work=?, installing=CASE WHEN ? THEN NULL ELSE installing END WHERE id=? AND lease=?")
      .run(work ? JSON.stringify(work) : null, this.uncleared ? 1 : 0, this.local.id, this.lease));
    if (changes) this.uncleared = false;
    return !!changes;
  }
  /** A crash between committing the claim and installing the loop file leaves
   * the same immutable intent here. Never consume it twice after activation. */
  start(resume: (work?: Work) => void, asked: boolean) {
    const offer = this.sql(asked, () => this.offer());
    if (offer && offer.phase !== "aborted") { this.host.freeze(); return; }
    const row = this.sql(asked, () => this.db.prepare("SELECT installing, work FROM owners WHERE id=? AND lease=?").get(this.local.id, this.lease));
    if (!row) throw new Error("Stale monitor runtime");
    if (row.installing) this.host.install(JSON.parse(String(row.installing)) as Bundle);
    this.frozen = false;
    try {
      resume(row.work ? JSON.parse(String(row.work)) as Work : undefined);
      if (row.installing) {
        this.uncleared = true;
        const result = this.sql(asked, () => this.db.prepare("UPDATE owners SET installing=NULL WHERE id=? AND lease=?").run(this.local.id, this.lease));
        if (!result.changes) throw new Error("Stale monitor runtime");
        this.uncleared = false;
      }
    } catch (error) {
      // The bundle is installed and active. The next save clears its intent.
      if (this.uncleared && error instanceof CustodyUnavailable) return;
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
      if (!this.active(true) || !offer.bundle) return mismatch;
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
    if (!this.active(true)) return refused("Monitor recovery is incomplete; reopen the session");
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
    if (!addressed(q, this.local.id)) return;
    try {
      if (!this.sql(true, () => this.current())) return;
    } catch (error) {
      if (!(error instanceof CustodyUnavailable)) throw error;
      refuseTransfer(raw, this.local.id, error); return;
    }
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
          this.start(resume, true);
        }
      }
      q.out = result;
    } catch {
      q.out = refused("Cannot verify monitor custody. Check local storage and retry the same transfer; do not replay commands");
    } finally { this.changing = false; }
  }
  bind(event: SessionShutdownEvent) {
    if (this.closed || !this.frozen || event.reason !== "new" || !event.targetSessionFile) return;
    this.sql(false, () => this.current() && this.atomic(() => {
      const offer = this.offer();
      if (offer?.mode === "rotate" && offer.phase === "offered" && !offer.targetFile) {
        this.put(this.local.id, { ...offer, targetFile: event.targetSessionFile });
      }
    }));
  }
  /** This process may live on with another session, so it says that it is done
   * with this one. After a reload it is not. */
  release() {
    if (!this.closed) this.sql(false, () => this.db.prepare("UPDATE owners SET lease=NULL WHERE id=? AND lease=?").run(this.local.id, this.lease));
  }
  close() {
    if (this.closed) return;
    this.closed = true;
    try { this.db.close(); } catch { /* process exit releases it */ }
  }
}
