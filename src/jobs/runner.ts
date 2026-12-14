/** Private, single-use child. Only the inherited descriptor can supply a command. */
import { existsSync, readFileSync, renameSync, unlinkSync, utimesSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { MonitorManager } from "../monitor-manager.ts";
import type { MonitorProgress } from "../types.ts";
import { directory, type JobRef, privateDirectory, readRecord, writeRecord } from "./files.ts";

const { command, job }: { command: string; job: JobRef } = JSON.parse(readFileSync(0, "utf8"));
const dir = directory(job.waitId);
privateDirectory(dir);
writeFileSync(join(dir, "started"), "", { mode: 0o600, flag: "wx" });
let signal = 0;
let previous: string | undefined;
let dirty = false;
const manager = new MonitorManager((event, payload) => {
  if (event === "monitor:signal") {
    const key = JSON.stringify((payload as { outcome: unknown }).outcome);
    if (previous !== key) signal++;
    previous = key;
  }
  dirty = true;
}, undefined, { outputDirectory: dir });
const { id } = manager.create(command, undefined, job.timeout);
manager.setOnChange(() => { dirty = true; });
function publish(terminal: boolean) {
  const current = manager.list()[0];
  if (!current || (!terminal && current.status !== "running")) return;
  const entry = { ...current, command: "[background command]", startedAt: job.startedAt, id: job.id, waitId: job.waitId };
  writeRecord(join(dir, "state"), { entry, signal, captureError: manager.outputError(id) }, terminal);
  dirty = false;
}
manager.onTerminal(id, () => {
  // Stop is not terminal until the process group has been reaped or escalated.
  clearInterval(control);
  publish(true);
});
const progress = join(dir, "progress");
const stop = join(dir, "stop");
let lastHeartbeat = 0;
const control = setInterval(() => {
  if (existsSync(stop)) {
    void manager.stop(id);
    return;
  }
  if (existsSync(progress)) {
    // A concurrent overwrite must stay visible for the next tick.
    const path = join(dir, "applying");
    try {
      renameSync(progress, path);
      const change = readRecord(path) as Omit<MonitorProgress, "source" | "updatedAt">;
      manager.updateProgress(id, change);
      unlinkSync(path);
      dirty = true;
    } catch { /* leave command running if the control file is unavailable */ }
  }
  const now = Date.now();
  if (dirty || now - lastHeartbeat >= 10_000) {
    if (dirty) publish(false);
    else utimesSync(join(dir, "state"), now / 1000, now / 1000);
    lastHeartbeat = now;
  }
}, 100);
publish(false);
