import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { make, store, tick } from './harness.mjs';

test('only six tools at opening with native search; eight without', async t => {
  const a = await make(undefined, { search: true }), old = await make();
  t.after(async () => { await a.shutdown(); await old.shutdown(); });
  for (const h of [a, old]) await h.hook('before_agent_start', { prompt: 'LoopUpdate MonitorUpdate' });
  const sizes = [...a.tools.values()].filter(tool => a.active().includes(tool.name)).map(({ name: n, description: d, parameters: p, promptGuidelines = [] }) => [n, JSON.stringify({ n, d, p }).length, promptGuidelines.join('\n').length]);
  assert.ok(sizes.reduce((sum, [, size]) => sum + size, 0) <= 2708 && sizes.reduce((sum, [, , rules]) => sum + rules, 0) <= 329, JSON.stringify(sizes));
  for (const name of ['LoopUpdate', 'MonitorUpdate']) {
    assert.equal(a.tools.get(name).exposure, 'deferred');
    assert.ok(!a.active().includes(name));
    assert.ok(old.active().includes(name));
  }
  assert.ok(a.active().includes('tool_search'));
});

test('install LoopUpdate before sending the first dynamic wake, and on restore even while paused', async t => {
  let atWake;
  const a = await make(undefined, { search: true, onSend: (_, active) => { atWake = active; } });
  t.after(() => a.shutdown());
  await a.tool('LoopCreate', { trigger: 'idle', triggerType: 'idle', prompt: 'goal' });
  await tick();
  assert.ok(atWake?.includes('LoopUpdate'));
  assert.ok(!atWake.includes('MonitorUpdate'));
  const id = randomUUID(), saved = store(id);
  const loop = saved.create({ type: 'dynamic' }, 'goal', { recurring: true, dynamic: { goal: 'goal', iteration: 0 } });
  saved.pause(loop.id, 'manual', 'later');
  const b = await make(id, { search: true });
  t.after(() => b.shutdown());
  assert.ok(b.active().includes('LoopUpdate'));
});
