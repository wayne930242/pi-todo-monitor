import { closeSync, fstatSync, lstatSync, openSync, readFileSync, readSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { type JobRef, root } from "../jobs/files.ts";
import { glance } from "../jobs/status.ts";
import type { LoopStoreData, MonitorEntry } from "../types.ts";
import { validSession, type Work } from "./custody.ts";
import type { PendingNotification } from "./notification-runtime.ts";
import { resolveLoopStorePath } from "./scope.ts";

/** A monitor that is over and whose `onDone` or `onSignal` wake has not reached the agent. */
export interface PendingMonitorWake {
  /** `monitor:<uuid>`: unique, while `monitorId` is a small number of its session. */
  waitId: string;
  monitorId: string;
  /** Also unset for a monitor that an older version started. */
  description?: string;
  ended: "completed" | "error" | "timeout" | "lost";
  exitCode?: number;
  /** When it ended; for `lost`, its last heartbeat. */
  at: number;
}

// The schema read and the row read can each meet a lock: 200 ms together.
const LOCK_MS = 100;
const CHUNK = 1024 * 1024;

function record(id: string) {
  const path = join(root, "custody.sqlite");
  if (!lstatSync(path, { throwIfNoEntry: false })) return;
  const db = new DatabaseSync(path, { readOnly: true });
  try {
    db.exec(`PRAGMA busy_timeout=${LOCK_MS}`);
    return db.prepare("SELECT file, work, installing, (SELECT offer FROM offers WHERE source=owners.id) AS offer FROM owners WHERE id=?").get(id);
  } finally { db.close(); }
}

/** Not through LoopStore: it creates folders and repairs a damaged file. */
function loopsOf(id: string) {
  const path = resolveLoopStorePath(id)!;
  if (!lstatSync(path, { throwIfNoEntry: false })) return [];
  return (JSON.parse(readFileSync(path, "utf8")) as LoopStoreData).loops;
}

/** The notices pi has written into the transcript, which the saved record can
 * still list as pending. Reads from the end, back to the first of them. */
function delivered(file: string, notices: PendingNotification[]): Set<string> {
  const missing = new Set(notices.flatMap(item => item.noticeId ?? [])), found = new Set<string>();
  const since = Math.min(...notices.map(item => item.timestamp));
  const fd = openSync(file, "r");
  try {
    let end = fstatSync(fd).size, size = CHUNK, rest: Buffer = Buffer.alloc(0), old = false;
    while (end > 0 && missing.size && !old) {
      const from = Math.max(0, end - size), part = Buffer.alloc(end - from);
      if (readSync(fd, part, 0, part.length, from) !== part.length) throw new Error("Transcript changed while it was read");
      const text = Buffer.concat([part, rest]);
      end = from;
      // A line that starts before this part is read with the next one.
      const cut = from ? text.indexOf(10) + 1 : 0;
      if (from && !cut) { rest = text; size *= 2; continue; }
      rest = text.subarray(0, cut);
      const lines = text.toString("utf8", cut).split("\n");
      for (const line of lines) {
        if (!line.includes('"pi-loop-monitor"')) continue;
        let entry: { type?: string; customType?: string; details?: { noticeIds?: unknown } };
        try { entry = JSON.parse(line); } catch { continue; } // Cut off by the crash: pi skips it too.
        if (entry.type !== "custom_message" || entry.customType !== "pi-loop-monitor" || !Array.isArray(entry.details?.noticeIds)) continue;
        for (const id of entry.details.noticeIds) if (missing.delete(id)) found.add(id);
      }
      const first = /"timestamp":"([^"]+)"/.exec(lines[0]?.slice(0, 500) ?? "")?.[1];
      old = !!first && Date.parse(first) < since - 60_000;
    }
  } finally { closeSync(fd); }
  return found;
}

function read(id: string): PendingMonitorWake[] {
  const row = record(id);
  if (!row?.work) return [];
  if (row.offer && (JSON.parse(String(row.offer)) as { phase: string }).phase !== "aborted") return [];
  if (row.installing) throw new Error("A transfer to this session is not finished");
  const { clean, jobs, notifications } = JSON.parse(String(row.work)) as Work;
  if (clean) return [];
  const now = Date.now(), wakes = new Map<string, PendingMonitorWake>();
  const add = (job: Pick<JobRef, "waitId" | "id" | "description">, { stopReason, status, exitCode }: Pick<MonitorEntry, "stopReason" | "status" | "exitCode">, at: number) => {
    if (status === "running" || stopReason === "manual") return;
    const ended = stopReason ?? (status === "completed" ? "completed" : "error");
    wakes.set(job.waitId, { waitId: job.waitId, monitorId: job.id, ...(job.description ? { description: job.description } : {}), ended, ...(exitCode === undefined ? {} : { exitCode }), at });
  };

  // 1. The session saw the end and queued the wake. Its loop is gone, so a
  // queued timeout alert no longer tells whether `onSignal` was set: left out.
  const queued = notifications.pending.filter(item => !item.waitOnly && item.deliveryGroup === "monitor-terminal" &&
    typeof item.trigger !== "string" && item.trigger.type === "event" && item.trigger.source === "monitor:done");
  const seen = queued.length && row.file ? delivered(String(row.file), queued) : new Set<string>();
  for (const { noticeId, waitIds, monitorId, monitorOutcome, timestamp } of queued) {
    const waitId = waitIds?.find(item => item.startsWith("monitor:"));
    if (!waitId || !monitorId || !monitorOutcome || (noticeId && seen.has(noticeId))) continue;
    add({ waitId, id: monitorId, description: jobs.find(job => job.waitId === waitId)?.description }, monitorOutcome, timestamp);
  }

  // 2. Nobody saw the end: its loops are still there and fire at the next start.
  const fired = new Set(notifications.pending.flatMap(item => item.waitOnly ? [] : item.waitIds ?? []));
  const loops = jobs.some(job => !job.handled) ? loopsOf(id) : [];
  for (const job of jobs) {
    if (job.handled || fired.has(job.waitId)) continue;
    const sources = loops.flatMap(({ monitorWaitId, status, expiresAt, trigger }) =>
      monitorWaitId === job.waitId && status === "active" && now < expiresAt && trigger.type === "event" ? [trigger.source] : []);
    const asked = sources.includes("monitor:done");
    if (!asked && !sources.includes("monitor:signal")) continue;
    const entry = glance(job);
    // Without onDone, only the alert of a monitor that went silent wakes.
    if (asked || (sources.includes("monitor:timeout") && (entry.stopReason === "timeout" || entry.stopReason === "lost"))) add(job, entry, entry.completedAt ?? now);
  }
  return [...wakes.values()].sort((a, b) => a.at - b.at);
}

/**
 * The finished monitors of a session whose wake is still to be delivered, for
 * a program outside it that decides whether to open the session again. Ask it
 * only about a session whose pi is known to be gone: a live one looks the same.
 *
 * Empty after a clean quit or a transfer. `"unknown"` whenever something could
 * not be read; it waits at most 200 ms for a lock. It takes no ownership and
 * changes no record, so the next start of the session delivers the wake.
 *
 * `lost` is one look at the runner's heartbeat. For some seconds after the
 * machine wakes from sleep a live runner reads as lost too: act on it only
 * when a second call, a minute later, still says so.
 */
export function pendingMonitorWakes(sessionId: string): PendingMonitorWake[] | "unknown" {
  if (!validSession(sessionId)) return "unknown";
  try { return read(sessionId); } catch { return "unknown"; }
}
