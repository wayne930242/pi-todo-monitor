import assert from "node:assert/strict";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { discoverAndLoadExtensions } from "@earendil-works/pi-coding-agent";
import extension from "pi-todo-monitor";

const sandbox = process.cwd();
const pkg = join(sandbox, "node_modules", "pi-todo-monitor");
assert.equal(fileURLToPath(import.meta.resolve("pi-todo-monitor")), join(pkg, "dist", "index.js"));
assert.equal(typeof extension, "function");

const { extensions, errors } = await discoverAndLoadExtensions([pkg], sandbox, sandbox);
assert.deepEqual(errors, []);
assert.equal(extensions.length, 1);
const [{ tools, commands, resolvedPath }] = extensions;
assert.equal(resolvedPath, join(pkg, "src", "index.ts"));
assert.deepEqual([...commands.keys()].sort(), ["loop", "monitors"]);
assert.deepEqual([...tools.keys()].sort(), [
  "LoopCreate", "LoopDelete", "LoopList", "LoopUpdate",
  "MonitorCreate", "MonitorList", "MonitorStop", "MonitorUpdate",
]);
const execute = (tool, args = {}) => tools.get(tool).definition.execute("test", args, undefined, undefined, { cwd: sandbox });
assert.equal((await execute("MonitorList")).content[0].text, "No monitors.");
await assert.rejects(execute("MonitorCreate", { herdrPaneId: "pane" }), /requires onSignal/);
const args = { trigger: "build:done", prompt: "Check the build" };
assert.equal((await execute("LoopCreate", { ...args, readOnly: true })).details.tone, "error");
assert.equal((await execute("LoopCreate", args)).details.tone, "success");
assert.match((await execute("LoopList")).content[0].text, /#1 \[active\] Check the build/);
assert.equal((await execute("LoopDelete", { id: "1" })).details.tone, "success");
assert.equal((await execute("LoopList")).details.summary, "No loops");

// A .ts entry inside node_modules must select the packaged JS runner.
const started = await execute("MonitorCreate", { command: "printf packaged", timeout: 0 });
assert.match(started.details.waitId, /^monitor:/);
let listed;
for (let i = 0; i < 100; i++) {
  await new Promise(resolve => setTimeout(resolve, 50));
  listed = await execute("MonitorList");
  if (listed.content[0].text.includes("[completed]")) break;
}
assert.match(listed.content[0].text, /\[completed\].*exit=0/);
assert.match(listed.content[0].text, /\| packaged/);
assert.equal(listed.details.waits[0].waitId, started.details.waitId);
