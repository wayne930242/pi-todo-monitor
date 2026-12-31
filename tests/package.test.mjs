import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { copyFileSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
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

test("the custody transition table owns all phase writes and renders the published chart", async () => {
  const { TRANSITIONS } = await import("../src/runtime/custody.ts");
  const chart = ['stateDiagram-v2', ...TRANSITIONS.map(([from, op, to]) => `    ${from} --> ${to}: ${op}`)].join('\n');
  assert.equal(read('docs/REFERENCE.md').split('```mermaid\n')[1].split('\n```')[0], chart);
  const source = read('src/runtime/custody.ts');
  const outsideWriter = text => /\.phase\s*=(?!=)|\bphase:\s*['"](?:claimed|offered|aborted)['"]\s*[,}]/.test(text);
  assert.equal(outsideWriter(source + 'offer.phase = "claimed";'), true);
  assert.equal(outsideWriter(source), false);
  assert.equal(source.match(/phase: row\[2\]/g)?.length, 1);
});

test("only a SQLite without the WAL-reset fault may switch the shared file", async () => {
  const { walIsSafe } = await import("../src/runtime/custody.ts");
  const safe = ["3.44.6", "3.44.9", "3.50.7", "3.51.3", "3.53.4", "4.0.0"];
  const unsafe = ["3.44.5", "3.45.0", "3.46.1", "3.50.4", "3.50.6", "3.51.0", "3.51.2", "", "unknown"];
  assert.deepEqual([...safe, ...unsafe].filter(walIsSafe), safe);
});

test("npm archive exposes a reloadable Pi extension and compiled Node exports", (t) => {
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

  // Stop Node and TypeScript from resolving the checkout's package self-reference.
  writeFileSync(join(sandbox, "package.json"), JSON.stringify({ private: true, type: "module" }));
  for (const file of ["consumer.mts", "extension.mjs", "harness.mjs", "runtime.mjs", "busy.mjs", "two-pis.mjs", "tool-budget.mjs"]) copyFileSync(join("tests", file), join(sandbox, file));
  const options = { cwd: sandbox, stdio: "inherit", env: { ...process.env, HOME: sandbox, USERPROFILE: sandbox } };
  execFileSync("tsc", ["--ignoreConfig", "--noEmit", "--strict", "--module", "nodenext", "--resolveJsonModule", "--types", "node", "consumer.mts"], options);
  execFileSync(process.execPath, ["consumer.mts"], options);

  execFileSync(process.execPath, ["extension.mjs"], options);
  // A nested node --test otherwise detects the parent runner and skips its own suite.
  delete options.env.NODE_TEST_CONTEXT;
  execFileSync(process.execPath, ["--test", "runtime.mjs", "busy.mjs", "two-pis.mjs", "tool-budget.mjs"], options);
});
