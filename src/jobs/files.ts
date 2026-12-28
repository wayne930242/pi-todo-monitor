import { randomUUID } from "node:crypto";
import { closeSync, constants, fsyncSync, lstatSync, mkdirSync, openSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { dirname, join } from "node:path";
import type { MonitorEntry } from "../types.ts";

export const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
export const root = join(homedir(), ".pi", "loops", "monitor-v1");
export interface JobRef {
  id: string;
  waitId: string;
  timeout: number;
  startedAt: number;
  /** For a reader outside the session (runtime/pending-wakes.ts). */
  description?: string;
  handled?: boolean;
  lostAt?: number;
  outputLines?: number;
  signal?: number;
}
export interface JobSnapshot {
  entry: MonitorEntry;
  signal: number;
  captureError?: string;
}

export function privateDirectory(path: string, create = false) {
  if (create) mkdirSync(path, { recursive: true, mode: 0o700 });
  const stat = lstatSync(path);
  if (!stat.isDirectory() || (process.getuid && (stat.uid !== process.getuid() || (stat.mode & 0o077) !== 0))) {
    throw new Error("Monitor custody requires a private directory");
  }
}

export function directory(waitId: string) {
  if (!waitId.startsWith("monitor:") || !UUID.test(waitId.slice(8))) throw new Error("Invalid monitor identity");
  return join(root, waitId.slice(8));
}

export function writeRecord(path: string, value: unknown, durable = false) {
  const temp = `${path}.${randomUUID()}.tmp`;
  writeFileSync(temp, JSON.stringify(value), { mode: 0o600, flag: "wx", flush: durable });
  renameSync(temp, path);
  if (durable && process.platform !== "win32") {
    const fd = openSync(dirname(path), "r");
    try { fsyncSync(fd); } finally { closeSync(fd); }
  }
}

export function readRecord(path: string): unknown {
  const fd = openSync(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0));
  try { return JSON.parse(readFileSync(fd, "utf8")); } finally { closeSync(fd); }
}

export function snapshot(job: JobRef): JobSnapshot {
  const dir = directory(job.waitId);
  privateDirectory(dir);
  const result = readRecord(join(dir, "state")) as JobSnapshot;
  if (result?.entry?.waitId !== job.waitId || result.entry.id !== job.id || result.entry.startedAt !== job.startedAt ||
    !["running", "completed", "error", "stopped"].includes(result.entry.status) || !Array.isArray(result.entry.outputBuffer)) {
    throw new Error("Monitor runner identity or state is invalid");
  }
  return result;
}
