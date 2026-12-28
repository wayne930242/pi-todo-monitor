import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { closeSync, existsSync, mkdirSync, openSync, rmSync, unlinkSync, writeSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { MAX_RUNNING_MONITORS, MONITOR_RETENTION_MS } from "../monitor-manager.ts";
import { MonitorOutputLog } from "../monitor-output-log.ts";
import { CustodyUnavailable } from "../runtime/custody.ts";
import type { MonitorEntry, MonitorProgress } from "../types.ts";
import { directory, type JobRef, type JobSnapshot, privateDirectory, root, writeRecord } from "./files.ts";
import { LOST_RUNNER, type Observation, observe, placeholder, readJob, verifyJob } from "./status.ts";

interface Job extends Observation {
  entry: MonitorEntry;
  captureError?: string;
  stopping?: Promise<boolean>;
}
interface JobOptions {
  pi: ExtensionAPI;
  guard(fn: () => void): void;
  active(): boolean;
  /** Asked: waits, and throws when the state was not saved. */
  checkpoint(asked?: boolean): boolean;
  /** Throws while the database cannot save a wake; false when displaced. */
  writable(): boolean;
  /** Runs once the wakes queued so far are saved. */
  afterSave(fn: () => void): void;
  update(): void;
  terminal(entry: MonitorEntry): void;
  problem(message: string): void;
}

// Never launch a command from a custody snapshot. The inherited, unlinked fd
// also works if the source exits before the runner has even started reading.
function spawnOnce(job: Job) {
  const dir = directory(job.ref.waitId);
  privateDirectory(root, true);
  mkdirSync(dir, { mode: 0o700 });
  writeRecord(join(dir, "state"), { entry: placeholder(job.ref), signal: 0 }, true);
  const path = join(dir, "input");
  const fd = openSync(path, "wx+", 0o600);
  try {
    unlinkSync(path);
    const bytes = Buffer.from(JSON.stringify({ job: job.ref, command: job.entry.command }));
    for (let offset = 0; offset < bytes.length;) {
      const n = writeSync(fd, bytes, offset, bytes.length - offset, offset);
      if (!n) throw new Error("Cannot write monitor launch descriptor");
      offset += n;
    }
    // Node will not strip TS inside node_modules. Packed sources use the
    // matching compiled runner; a source checkout needs no prior build.
    const module = new URL(import.meta.url);
    const packed = module.pathname.includes("/node_modules/") && module.pathname.endsWith(".ts");
    const script = fileURLToPath(new URL(packed ? "../../dist/jobs/runner.js" : module.pathname.endsWith(".ts") ? "./runner.ts" : "./runner.js", module));
    if (!existsSync(script)) throw new Error("Monitor runner not installed");
    const child = spawn(process.execPath, [script], { stdio: [fd, "ignore", "ignore"], detached: true, windowsHide: true });
    child.on("error", () => {
      if (existsSync(join(dir, "started")) || !existsSync(dir)) return;
      try { writeRecord(join(dir, "state"), { entry: { ...placeholder(job.ref), status: "error", completedAt: Date.now() }, signal: 0 }, true); }
      catch { /* full disk: with no heartbeat the job ends as lost */ }
    });
    child.unref();
  } finally { closeSync(fd); }
}

/** Observer of independently running commands. It owns no signalable PIDs. */
export class JobManager {
  private readonly jobs = new Map<string, Job>();
  private timer?: ReturnType<typeof setInterval>;
  private nextId = 1;
  private fault?: string;
  private readonly options: JobOptions;
  constructor(options: JobOptions) { this.options = options; }

  refs() { return [...this.jobs.values()].map(({ ref, entry }) => ({ ...ref, outputLines: entry.outputLines })); }
  list() { return [...this.jobs.values()].map(job => job.entry); }
  get(id: string) { return this.jobs.get(id)?.entry; }
  readOutput(id: string, offset?: number) {
    const job = this.jobs.get(id);
    if (!job) throw new Error("Monitor output is no longer available");
    return MonitorOutputLog.readFile(join(directory(job.ref.waitId), "output.log"), offset, job.captureError);
  }

  create(command: string, description?: string, timeout = 300000): MonitorEntry {
    if (!this.options.active()) throw new Error("Monitor transfer in progress");
    if (this.list().filter(m => m.status === "running").length >= MAX_RUNNING_MONITORS) throw new Error("Maximum of 25 running monitors reached");
    if (!Number.isFinite(timeout) || timeout < 0) throw new Error("Monitor timeout must be a finite nonnegative number");
    const ref: JobRef = { id: String(this.nextId++), waitId: `monitor:${randomUUID()}`, timeout, startedAt: Date.now(),
      ...(description ? { description: description.slice(0, 200) } : {}) };
    const entry = { ...placeholder(ref), command, description };
    this.jobs.set(ref.id, { ref, entry });
    return entry;
  }

  launch(id: string) {
    const job = this.jobs.get(id)!;
    // Without its reference on record, a command could outlive every owner.
    if (!this.options.checkpoint(true)) throw new Error("Monitor transfer in progress");
    spawnOnce(job);
    this.observe();
    const { command, description, timeout, startedAt } = job.entry;
    try { this.options.pi.events.emit("monitor:started", { monitorId: id, waitId: job.ref.waitId, command, description, timeout, timestamp: startedAt }); }
    catch { this.options.problem(`Monitor #${id} is running but its start notice failed. Do not restart it.`); }
  }
  rollback(id: string) {
    this.jobs.delete(id);
    this.options.checkpoint();
  }

  restore(refs: JobRef[], nextId: number) {
    this.detach();
    this.nextId = nextId;
    for (const ref of refs) {
      // A queued completion is flushable immediately after claim. Do not
      // mistake it for a running monitor while waiting for the first refresh.
      this.nextId = Math.max(this.nextId, Number(ref.id) + 1);
      let saved: JobSnapshot | undefined;
      if (ref.handled) {
        try { saved = readJob(ref); }
        catch (error) {
          // An older shutdown could prune files before saving the checkpoint.
          // The outbox, not this already-consumed record, owns any pending wake.
          if ((error as NodeJS.ErrnoException).code === "ENOENT") continue;
          throw error;
        }
      }
      this.jobs.set(ref.id, { ref, entry: saved?.entry ?? placeholder(ref), captureError: saved?.captureError });
    }
    if (this.jobs.size) this.observe();
  }
  get counter() { return this.nextId; }
  private observe() {
    this.timer ??= setInterval(() => this.options.guard(() => this.refresh()), 250);
    this.timer.unref();
  }
  detach() {
    clearInterval(this.timer);
    this.timer = undefined;
    this.jobs.clear();
    this.fault = undefined;
  }
  unresolved(): string[] {
    const errors = this.fault ? [this.fault] : [];
    for (const { ref, stopping } of this.jobs.values()) {
      if (stopping) errors.push(`Monitor #${ref.id} is stopping; retry after it settles`);
      try { verifyJob(ref); } catch { errors.push(`Monitor #${ref.id} has no verifiable runner or terminal record; inspect before retrying`); }
    }
    return errors;
  }
  refresh() {
    if (!this.jobs.size || !this.options.active()) return;
    let problem: string | undefined;
    for (const job of this.jobs.values()) {
      try {
        if (job.ref.handled && (job.entry.completedAt ?? Infinity) + MONITOR_RETENTION_MS <= Date.now()) {
          if (!this.options.writable()) return;
          this.jobs.delete(job.ref.id);
          this.options.checkpoint();
          this.cleanup(job);
          this.options.update();
          continue;
        }
        if (job.ref.handled && job.entry.status !== "running") continue;
        const current = observe(job);
        if (!current) continue;
        this.consume(job, current.value);
        job.stamp = current.stamp;
      } catch (error) {
        if (error instanceof CustodyUnavailable) throw error; // Not a fault of the job: the next tick reads it again.
        problem = `Monitor #${job.ref.id} custody is uncertain. Inspect the runner and storage; no command was replayed.`;
      }
    }
    if (problem && this.fault !== problem) this.options.problem(problem);
    this.fault = problem;
    if (!this.jobs.size) { clearInterval(this.timer); this.timer = undefined; }
  }
  private consume(job: Job, current: JobSnapshot) {
    const { ref, entry: old } = job;
    const news = !ref.handled && (current.entry.status !== "running" || current.signal > (ref.signal ?? 0));
    if (news && !this.options.writable()) return;
    const entry = { ...current.entry, command: old.command, description: old.description };
    job.entry = entry;
    job.captureError = current.captureError;
    if (ref.handled) return;
    const payload = { monitorId: ref.id, outputLines: entry.outputLines, reportedOutcome: entry.reportedOutcome, exitCode: entry.exitCode };
    const emit = (name: string, extra: object) => this.options.pi.events.emit(name, { ...payload, ...extra });
    if (entry.outputLines > old.outputLines) emit("monitor:output", {
      line: entry.outputBuffer.at(-1), droppedLines: entry.outputLines - old.outputLines - 1, timestamp: entry.lastOutputAt,
    });
    if (entry.status === "running") {
      if (current.signal > (ref.signal ?? 0) && entry.reportedOutcome) {
        emit("monitor:signal", { outcome: entry.reportedOutcome, revision: current.signal, timestamp: Date.now() });
        ref.signal = current.signal;
        this.options.checkpoint();
      }
    } else {
      emit("monitor:finished", { waitId: ref.waitId, status: entry.status, reason: entry.stopReason });
      if (entry.stopReason !== "manual") emit(entry.status === "completed" ? "monitor:done" : "monitor:error",
        entry.stopReason === "timeout" ? { error: `No monitor activity for ${entry.timeout}ms` } :
          entry.stopReason === "lost" ? { error: LOST_RUNNER } : {});
      this.options.terminal(entry);
      this.options.afterSave(() => {
        ref.handled = true;
        this.options.checkpoint();
      });
      if (entry.stopReason === "lost") this.options.problem(`Monitor #${ref.id}: ${LOST_RUNNER}`);
    }
    this.options.update();
  }
  updateProgress(id: string, progress: Omit<MonitorProgress, "source" | "updatedAt">) {
    const job = this.jobs.get(id);
    if (job?.entry.status !== "running" || !this.options.active()) return;
    writeRecord(join(directory(job.ref.waitId), "progress"), progress);
    job.entry.progress = { ...job.entry.progress, ...progress, source: "agent", updatedAt: Date.now() };
    return job.entry;
  }
  async stop(id: string) {
    const job = this.jobs.get(id);
    if (!job || !this.options.active()) return false;
    if (job.stopping) return job.stopping;
    if (job.entry.status !== "running") return false;
    job.stopping = this.requestStop(job).finally(() => { job.stopping = undefined; });
    return job.stopping;
  }
  private async requestStop(job: Job, shutdown = false) {
    const start = Date.now();
    const path = join(directory(job.ref.waitId), "stop");
    if (!existsSync(path)) writeRecord(path, true, true);
    while (Date.now() - start < 8_000) {
      const current = readJob(job.ref);
      if (current.entry.status !== "running") {
        try { if (!shutdown && this.options.active()) this.consume(job, current); }
        catch (error) { if (!(error instanceof CustodyUnavailable)) throw error; } // The next tick records the stop.
        return current.entry.stopReason === "manual";
      }
      await new Promise(resolve => setTimeout(resolve, 50));
    }
    throw new Error(`Monitor #${job.ref.id} did not confirm stop; inspect the runner`);
  }
  private cleanup(job: Job) {
    rmSync(directory(job.ref.waitId), { recursive: true, force: true });
  }
  async shutdown(commit: (unconfirmed: JobRef[]) => boolean) {
    const jobs = [...this.jobs.values()];
    this.detach();
    const results = await Promise.allSettled(jobs.map(async job => {
      if (job.entry.status === "running") await (job.stopping ?? this.requestStop(job, true));
    }));
    const confirmed = (i: number) => results[i]?.status === "fulfilled";
    const unconfirmed = jobs.filter((_, i) => !confirmed(i)).map(job => job.ref);
    // A replacement owner may already be reading these files. Never prune
    // before durably removing the references under the shutdown lease.
    if (!commit(unconfirmed)) return;
    for (const [i, job] of jobs.entries()) {
      if (confirmed(i)) this.cleanup(job);
      else this.options.problem(`Monitor #${job.ref.id} did not confirm stop. Reopen the session to check it; do not replay the command.`);
    }
  }
}
