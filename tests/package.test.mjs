import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { copyFileSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";

const name = "pi-todo-monitor";
const read = (path) => readFileSync(path, "utf8");

// Node caches relative JavaScript modules across /reload, unlike Pi's TypeScript loader.
test("all relative extension imports and re-exports use TypeScript", () => {
  for (const file of readdirSync("src", { recursive: true })) {
    if (!file.endsWith(".ts")) continue;
    const source = read(join("src", file));
    for (const [, specifier] of source.matchAll(/\b(?:from|import)\s*(?:\(\s*)?["'](\.[^"']+)["']/g)) {
      assert.match(specifier, /\.ts$/, `${file} imports ${specifier}`);
    }
  }
});

test("npm archive exposes a reloadable Pi extension and compiled Node exports", async (t) => {
  const sandbox = mkdtempSync(join(import.meta.dirname, "consumer-"));
  t.after(() => rmSync(sandbox, { recursive: true, force: true }));
  execFileSync("npm", ["pack", "--silent", "--pack-destination", sandbox]);
  const pkg = join(sandbox, "node_modules", name);
  mkdirSync(pkg, { recursive: true });
  const [tarball] = readdirSync(sandbox).filter((file) => file.endsWith(".tgz"));
  execFileSync("tar", ["-xzf", join(sandbox, tarball), "-C", pkg, "--strip-components=1"]);
  const manifest = JSON.parse(read(join(pkg, "package.json")));
  assert.equal(manifest.name, name);
  assert.deepEqual(manifest.pi.extensions, ["./src/index.ts"]);
  assert.ok(manifest.keywords.includes("pi-package"));
  assert.equal(manifest.license, "MIT");
  assert.equal(createHash("sha256").update(readFileSync(join(pkg, "LICENSE"))).digest("hex"),
    "09c495142b5ed7cfc46d229f250a9e30e4ea88b6f54717e674352dbbaa5e90fd");
  assert.match(read(join(pkg, "NOTICE")), /516ebdf56654b944003f4d8fd3c8e6860f3e1f54/);
  for (const peer of ["@earendil-works/pi-coding-agent", "@earendil-works/pi-tui", "typebox"]) {
    assert.equal(manifest.peerDependencies[peer], "*");
    assert.equal(manifest.dependencies?.[peer], undefined);
  }
  assert.equal(manifest.peerDependenciesMeta["@abhishek944/pi-ask"].optional, true);
  assert.equal(manifest.exports["./api"].types, "./dist/api.d.ts");
  assert.equal(manifest.exports["./api"].import, "./dist/api.js");
  assert.equal(manifest.exports["."].import, "./dist/index.js");

  // Resolve bare package specifiers from a consumer, not the checkout's self-reference.
  copyFileSync("tests/consumer.mts", join(sandbox, "consumer.mts"));
  const options = { cwd: sandbox, stdio: "inherit", env: { ...process.env, HOME: sandbox, USERPROFILE: sandbox } };
  execFileSync("tsc", ["--ignoreConfig", "--noEmit", "--strict", "--module", "nodenext", "--resolveJsonModule", "--types", "node", "consumer.mts"], options);
  execFileSync(process.execPath, ["consumer.mts"], options);

  const { discoverAndLoadExtensions } = await import("@earendil-works/pi-coding-agent");
  const { extensions, errors } = await discoverAndLoadExtensions([pkg], sandbox, sandbox);
  assert.deepEqual(errors, []);
  assert.equal(extensions.length, 1);
  const [{ tools, commands }] = extensions;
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
});
