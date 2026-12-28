import assert from "node:assert/strict";
import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { LoopStore, pendingMonitorWakes, resolveLoopStorePath, type LoopEntry, type PendingMonitorWake } from "pi-todo-monitor/api";
export type {
  DynamicLoopState, LoopExpiredPayload, LoopExpiryDisposition, LoopExpiryReason, LoopExpirySource,
  LoopFireOrigin, LoopPauseKind, LoopPauseRecord, LoopStatus, MonitorEntry, MonitorOutcome, MonitorProgress, Trigger,
} from "pi-todo-monitor/api";
import manifest from "pi-todo-monitor/package.json" with { type: "json" };

assert.equal(fileURLToPath(import.meta.resolve("pi-todo-monitor/api")),
  join(process.cwd(), "node_modules", "pi-todo-monitor", "dist", "api.js"));
assert.equal(manifest.name, "pi-todo-monitor");
assert.equal(resolveLoopStorePath(), undefined);
const directory = join(process.cwd(), ".pi", "loops");
const path = resolveLoopStorePath("previous-session");
assert.equal(path, join(directory, "loops-previous-session.json"));
assert.ok(path);
mkdirSync(directory, { recursive: true });
const now = Date.now();
const existing: LoopEntry = {
  id: "7", prompt: "Check the build", trigger: { type: "cron", schedule: "0 9 * * *" },
  createdAt: now, updatedAt: now, expiresAt: now + 86400000, recurring: true, status: "active",
  maxFires: 5, fireCount: 1, readOnly: true,
};
writeFileSync(path, JSON.stringify({ nextId: 8, loops: [existing] }));
const store = new LoopStore(path);
assert.equal(store.get("7")?.fireCount, 1);
assert.equal(store.get("7")?.readOnly, true);
assert.equal(store.create({ type: "event", source: "build:done" }, "Inspect result", { recurring: false }).id, "8");
assert.deepEqual(new LoopStore(path).list().map(({ id }) => id), ["7", "8"]);
const owed: PendingMonitorWake[] | "unknown" = pendingMonitorWakes("previous-session");
assert.deepEqual(owed, []);
