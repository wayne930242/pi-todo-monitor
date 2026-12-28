import { statSync } from "node:fs";
import { join } from "node:path";
import type { MonitorEntry } from "../types.ts";
import { directory, type JobRef, type JobSnapshot, snapshot } from "./files.ts";

export const LOST_RUNNER = "Runner lost. The command may still be running. It was not replayed. Verify its effects before retrying.";
const STALE_MS = 60_000;
// On wake from sleep the observer may run before the runner. Allow more
// than one 10s heartbeat interval on the observer's monotonic clock.
const GRACE_MS = 12_000;

export function placeholder(ref: JobRef): MonitorEntry {
  const { id, waitId, startedAt, timeout } = ref;
  return { id, waitId, startedAt, timeout, command: "[background command]", status: "running", outputBuffer: [], outputLines: ref.outputLines ?? 0 };
}

/** Once lost, the owner's checkpoint wins over even a late runner write. */
export function readJob(ref: JobRef): JobSnapshot {
  if (ref.lostAt !== undefined) {
    return { entry: { ...placeholder(ref), status: "error", stopReason: "lost", completedAt: ref.lostAt }, signal: ref.signal ?? 0 };
  }
  const value = snapshot(ref);
  if (ref.handled && value.entry.status === "running") throw new Error("Terminal record went backwards");
  return value;
}

function inspect(ref: JobRef) {
  const stat = statSync(join(directory(ref.waitId), "state"), { throwIfNoEntry: false });
  return stat && { stamp: `${stat.ino}:${stat.mtimeMs}:${stat.size}`, at: stat.mtimeMs, stale: Date.now() - stat.mtimeMs >= STALE_MS };
}

export function verifyJob(ref: JobRef) {
  if (readJob(ref).entry.status === "running" && inspect(ref)?.stale !== false) throw new Error("No recent runner heartbeat");
}

/** One look by a reader that owns nothing, so without the grace of observe(). */
export function glance(ref: JobRef): MonitorEntry {
  const entry = ref.lostAt !== undefined || inspect(ref) ? readJob(ref).entry : placeholder(ref);
  if (entry.status !== "running") return entry;
  const at = Math.trunc(inspect(ref)?.at ?? ref.startedAt);
  return Date.now() - at < STALE_MS ? entry : { ...entry, status: "error", stopReason: "lost", completedAt: at };
}

export interface Observation {
  ref: JobRef;
  stamp?: string;
  staleSince?: number;
}

/** Only the current observer may close a lost job. Never manufacture an
 * exit code or write to the runner's file, which a delayed runner may own. */
export function observe(job: Observation): { value: JobSnapshot; stamp?: string } | undefined {
  const { ref } = job;
  if (ref.lostAt !== undefined) return { value: readJob(ref) };
  const state = inspect(ref);
  if (state && !state.stale && state.stamp === job.stamp) return;
  const value = state && readJob(ref);
  if (state && value && (!state.stale || value.entry.status !== "running")) {
    job.staleSince = undefined;
    return { value, stamp: state.stamp };
  }
  // Also covers a crash after the launch checkpoint but before the initial
  // state file. A malformed record still fails closed in readJob above.
  job.staleSince ??= performance.now();
  if (performance.now() - job.staleSince < GRACE_MS) return;
  ref.lostAt = Date.now();
  return { value: readJob(ref) };
}
