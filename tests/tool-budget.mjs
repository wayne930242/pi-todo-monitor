import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createJob, make, store, tick, until } from './harness.mjs';

test('seven tools at opening with native search; eight without', async t => {
  const a = await make(undefined, { search: true }), old = await make();
  t.after(async () => { await a.shutdown(); await old.shutdown(); });
  for (const h of [a, old]) await h.hook('before_agent_start', { prompt: 'LoopUpdate MonitorUpdate' });
  const sizes = [...a.tools.values()].filter(tool => a.active().includes(tool.name)).map(({ name: n, description: d, parameters: p, promptGuidelines = [] }) => [n, JSON.stringify({ n, d, p }).length, promptGuidelines.join('\n').length]);
  assert.ok(sizes.reduce((sum, [, size]) => sum + size, 0) <= 3058 && sizes.reduce((sum, [, , rules]) => sum + rules, 0) <= 329, JSON.stringify(sizes));
  assert.equal(a.tools.get('LoopUpdate').exposure, 'deferred');
  assert.ok(!a.active().includes('LoopUpdate'));
  assert.ok(old.active().includes('LoopUpdate'));
  assert.ok(a.active().includes('MonitorUpdate'));
  assert.ok(a.active().includes('tool_search'));
});

test('install LoopUpdate before sending the first dynamic wake, and on restore even while paused', async t => {
  let atWake;
  const a = await make(undefined, { search: true, onSend: (_, active) => { atWake = active; } });
  t.after(() => a.shutdown());
  await a.tool('LoopCreate', { trigger: 'idle', triggerType: 'idle', prompt: 'goal' });
  await tick();
  assert.ok(atWake?.includes('LoopUpdate'));
  assert.ok(atWake.includes('MonitorUpdate'));
  const id = randomUUID(), saved = store(id);
  const loop = saved.create({ type: 'dynamic' }, 'goal', { recurring: true, dynamic: { goal: 'goal', iteration: 0 } });
  saved.pause(loop.id, 'manual', 'later');
  const b = await make(id, { search: true });
  t.after(() => b.shutdown());
  assert.ok(b.active().includes('LoopUpdate'));
});

test('a silent job survives two progress renewals without tool search', async t => {
  const h = await make(undefined, { search: true });
  t.after(() => h.shutdown());
  await h.hook('before_agent_start');
  assert.ok(h.active().includes('MonitorUpdate'));
  await createJob(h, { command: `node -e 'setTimeout(() => console.log("finished"), 9000)'`, timeout: 5000, onDone: 'report' });
  for (const [ms, current] of [[3000, 1], [4000, 2]]) {
    await delay(ms);
    assert.match(await h.tool('MonitorUpdate', { monitorId: '1', current, total: 3 }), /progress updated/);
  }
  await until(() => h.messages.length);
  assert.match(h.messages[0].content, /status=completed; exitCode=0/);
});

test('a failed tool selection cannot freeze custody during restore', async t => {
  const id = randomUUID();
  store(id).create({ type: 'dynamic' }, 'goal', { recurring: true, dynamic: { goal: 'goal', iteration: 0 } });
  let first = true;
  const h = await make(id, { search: true, onSelect() { if (first) { first = false; throw Error('display unavailable'); } } });
  t.after(() => h.shutdown());
  await h.hook('before_agent_start');
  assert.ok(h.active().includes('LoopUpdate'));
  assert.match(await h.tool('LoopList'), /goal/);
});
