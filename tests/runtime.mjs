import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { execFileSync, spawnSync } from 'node:child_process';
import { existsSync, readdirSync, readFileSync, rmSync, statSync, utimesSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { child, claim, createJob, createLoop, file, home, jobPath, make, pendingMonitorWakes, resolveLoopStorePath, savedOffer, source, store, tick, until, uuid, waitToken, watch } from './harness.mjs';

const gate = `node -e 'const fs=require("node:fs");fs.appendFileSync("${home}/runs", "x");const t=setInterval(()=>{if(fs.existsSync("${home}/go")){clearInterval(t);console.log("all done")}},25);setTimeout(()=>process.exit(1),9000).unref()'`;
if (process.argv[2] === '--dies') {
  const a = await make(process.argv[3], { busy: true });
  const said = [];
  for (const job of JSON.parse(process.argv[4])) said.push(await createJob(a, job));
  writeFileSync(join(home, `died-${a.id}`), JSON.stringify(said));
  process.kill(process.pid, 'SIGKILL');
}
if (child) {
  const a = await make(process.argv[3], { busy: true });
  const output = await createJob(a, { command: gate, onDone: 'finish once' });
  const prepared = a.transfer('prepare', { to: process.argv[4] });
  writeFileSync(join(home, 'offer'), JSON.stringify({ output, prepared }));
  process.exit(0); // Intentionally no session_shutdown: abrupt source exit.
}

test('legacy and new loop wait ids survive reload and paused schedule handover; only exact receiver may claim', async t => {
  const from = randomUUID();
  store(from).create({ type: 'cron', schedule: '0 1 * * *' }, 'before migration', { recurring: true });
  const path = resolveLoopStorePath(from);
  const legacy = JSON.parse(readFileSync(path));
  delete legacy.loops[0].waitId;
  writeFileSync(path, JSON.stringify(legacy));
  const a = await make(from), b = await make(), c = await make();
  t.after(async () => { await a.shutdown(); await b.shutdown(); await c.shutdown(); });
  const old = waitToken(await a.tool('LoopList'), 'loop');
  const token = waitToken(await createLoop(a), 'loop');
  assert.notEqual(old, token);
  await a.tool('LoopDelete', { id: '1', action: 'pause' });
  assert.equal(a.transfer('probe').active, true);
  assert.equal(a.transfer('prepare', { to: '../escape' })?.ok, false);
  const q = a.transfer('prepare', { to: b.id });
  assert.match(q.transferId, new RegExp(`^${uuid}$`));
  assert.equal(a.transfer('prepare', { to: b.id }).transferId, q.transferId);
  assert.equal(a.transfer('prepare', { to: c.id }).ok, false);
  assert.equal(a.transfer('receipt', { to: b.id, transferId: q.transferId }).ok, false);
  assert.equal(claim(c, a, q.transferId).ok, false);
  assert.equal(claim(b, a, randomUUID()).ok, false);
  assert.equal(claim(b, a).transferId, q.transferId);
  assert.equal(claim(b, a, q.transferId).ok, true);
  assert.equal(a.transfer('receipt', { to: c.id, transferId: q.transferId }).ok, false);
  assert.equal(a.transfer('receipt', { to: b.id, transferId: q.transferId }).ok, true);
  assert.equal(a.transfer('abort', { transferId: q.transferId }).ok, false);
  assert.equal(store(from).list().length, 0);
  const list = await b.tool('LoopList');
  assert.match(list, /#1 \[paused\]/);
  assert.ok(list.includes(old) && list.includes(token));
  assert.equal(store(b.id).list().length, 2);
  const fires = [];
  b.events.on('loop:fire', event => fires.push(event));
  a.events.emit('ready'); b.events.emit('ready'); await tick();
  assert.equal(a.messages.length, 0); assert.equal(b.messages.length, 1);
  assert.equal('dueAt' in fires[0], false);
  assert.equal('dueAt' in b.messages[0].details, false);
});

test('a session that never made a loop leaves no loop file behind', async t => {
  const id = randomUUID(), pi = await make(id), path = resolveLoopStorePath(id);
  t.after(() => pi.shutdown());
  await pi.tool('LoopList');
  assert.equal(existsSync(path), false, 'after the start');
  await pi.shutdown();
  assert.equal(existsSync(path), false, 'after the quit');
});

test('a wake due during the second handover keeps its original time and fires once after claim', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: Date.UTC(2026, 11, 17, 6) });
  const a = await make(), b = await make(), c = await make();
  const owners = [a, b, c], fires = [];
  t.after(async () => { for (const owner of owners) await owner.shutdown(); });
  for (const owner of owners) owner.events.on('loop:fire', event => fires.push([owner.id, event]));
  for (const prompt of ['active', 'paused']) {
    await a.tool('LoopCreate', { trigger: '5m', prompt, recurring: true, maxFires: 3 });
  }
  await a.tool('LoopDelete', { id: '2', action: 'pause' });
  const first = a.transfer('prepare', { to: b.id });
  const dueAt = JSON.parse(savedOffer(a.id)).bundle.clocks['1'];
  assert.ok(dueAt > Date.now());
  t.mock.timers.setTime(dueAt - 1000);
  assert.equal(claim(b, a, first.transferId).ok, true);
  await tick();
  const second = b.transfer('prepare', { to: c.id });
  assert.deepEqual(JSON.parse(savedOffer(b.id)).bundle.clocks, { 1: dueAt });
  const timestamp = dueAt + 42000;
  t.mock.timers.setTime(timestamp);
  for (const owner of owners) await owner.hook('turn_start');
  assert.equal(fires.length, 0);
  assert.equal(claim(c, b, second.transferId).ok, true);
  await tick();
  assert.equal(claim(c, b, second.transferId).ok, true);
  for (const owner of owners) await owner.settle();
  assert.deepEqual(fires.map(([id, event]) => [id, event.dueAt, event.timestamp]), [[c.id, dueAt, timestamp]]);
  assert.deepEqual(owners.map(owner => owner.messages.length), [0, 0, 1]);
  const { details, content } = c.messages[0];
  assert.equal(details.dueAt, dueAt);
  assert.equal(details.timestamp, timestamp);
  assert.ok(content.includes(new Date(dueAt).toISOString()));
  assert.ok(content.includes(new Date(timestamp).toISOString()));
  assert.deepEqual(store(c.id).list().map(loop => [loop.status, loop.maxFires - (loop.fireCount ?? 0)]),
    [['active', 2], ['paused', 3]]);
});

test('queued loop coalesces waiting UIDs, ignores prose and missing UID, and routes a late wait once', async t => {
  const a = await make(undefined, { busy: true });
  t.after(() => a.shutdown());
  const token = waitToken(await createLoop(a), 'loop');
  a.events.emit('ready');
  a.waits.push(watch(41, token), watch(42, token, ''), watch(43, `check ${token}`, 't_abcdefghi2'));
  a.changed(); a.changed(); await a.settle(); await a.settle();
  assert.equal(a.messages.length, 1);
  assert.match(a.messages[0].content, /inspect/);
  assert.match(a.messages[0].content, /#41.*t_abcdefghij/);
  assert.doesNotMatch(a.messages[0].content, /#42|#43/);
  a.waits.push(watch(88, token, 't_abcdefghik'));
  a.changed(); a.changed(); await a.settle(); await a.settle();
  assert.equal(a.messages.length, 2);
  assert.match(a.messages[1].content, /#88.*t_abcdefghik/);
  assert.doesNotMatch(a.messages[1].content, /#41/);
});

test('each actual recurring fire names the waiting todo, but changed events never repeat it', async t => {
  const a = await make(undefined, { busy: true });
  t.after(() => a.shutdown());
  const token = waitToken(await a.tool('LoopCreate', { trigger: 'review', prompt: 'inspect', recurring: true }), 'loop');
  a.waits.push(watch(24, token));
  for (const count of [1, 2]) {
    a.events.emit('review'); await a.settle(); a.changed(); await a.settle();
    assert.equal(a.messages.length, count);
    assert.match(a.messages.at(-1).content, /#24.*t_abcdefghij/);
  }
});

test('a queued one-shot claimed before import names its source todo without a second wake', async t => {
  const a = await make(undefined, { busy: true }), b = await make();
  t.after(async () => { await a.shutdown(); await b.shutdown(); });
  const token = waitToken(await createLoop(a), 'loop');
  const row = watch(4, token);
  a.waits.push({ ...row, subject: 'private subject' }, watch(6, `loop:${randomUUID()}`, 't_unrelateda'));
  a.events.emit('ready');
  assert.equal(store(a.id).list().length, 0); // Only the outbox still knows this loop.
  assert.equal(a.transfer('prepare', { to: b.id }).ok, true);
  const saved = JSON.parse(savedOffer(a.id));
  assert.equal(claim(b, a).ok, true);
  await b.settle();
  assert.equal(b.messages.length, 1);
  b.waits.push({ ...row, id: 18 }); b.changed(); b.changed(); await b.settle(); await b.settle();
  assert.deepEqual(b.messages.map(m => [m.details.trigger.source ?? m.details.trigger, m.details.todoWaits]), [['ready', [row]]]);
  assert.match(b.messages[0].content, /source #4.*t_abcdefghij/);
  assert.deepEqual(saved.bundle.notifications.sourceWaits, [{ ...row, from: a.id }]);
  assert.equal(a.messages.length, 0);
});

test('a claimed recurring loop annotates every fire before and after import, never the import itself', async t => {
  const a = await make(), b = await make();
  t.after(async () => { await a.shutdown(); await b.shutdown(); });
  const token = waitToken(await a.tool('LoopCreate', { trigger: 'review', prompt: 'inspect', recurring: true }), 'loop');
  const row = watch(4, token), local = { ...row, id: 18 };
  a.waits.push(row, watch(5, token, 't_abcdefghik'), watch(6, token, 't_abcdefghil'));
  b.waits.push({ uid: 't_abcdefghik', id: 19, until: '2099-01-01T00:00:00Z' });
  b.changed([...b.waits, { uid: 't_abcdefghil', status: 'completed' }]);
  assert.equal(a.transfer('prepare', { to: b.id }).ok, true);
  assert.equal(claim(b, a).ok, true);
  for (const count of [1, 2]) {
    b.events.emit('review'); await b.settle(); await b.settle();
    assert.equal(b.messages.length, count);
  }
  b.waits.push(local); b.changed(b.waits); b.changed(); await b.settle(); await b.settle();
  assert.deepEqual(b.messages.map(m => m.details.todoWaits), [[row], [row]]);
  b.events.emit('review'); await b.settle(); b.changed(); await b.settle();
  assert.deepEqual(b.messages.map(m => m.details.todoWaits), [[row], [row], [local]]);
  assert.match(b.messages[2].content, /Waiting todos: #18.*t_abcdefghij/);
});

test('a delayed journal receipt for one fire cannot acknowledge the next recurring fire', async t => {
  const entries = [], a = await make(), b = await make(undefined, { entries, uncommitted: true });
  t.after(async () => { await a.shutdown(); await b.shutdown(); });
  const token = waitToken(await a.tool('LoopCreate', { trigger: 'review', prompt: 'inspect', recurring: true }), 'loop');
  const row = watch(4, token), local = { ...row, id: 18 };
  a.waits.push(row);
  assert.equal(a.transfer('prepare', { to: b.id }).ok, true);
  assert.equal(claim(b, a).ok, true);
  b.waits.push(local); b.changed();
  b.events.emit('review'); await tick();
  assert.deepEqual(b.messages.map(m => m.details.todoWaits), [[local]]);
  b.events.emit('review');
  entries.push({ type: 'custom_message', ...b.messages[0] });
  await b.settle();
  assert.deepEqual(b.messages.map(m => m.details.todoWaits), [[local], [local]]);
  entries.push({ type: 'custom_message', ...b.messages[1] });
  await b.settle(); b.changed(); await b.settle();
  assert.equal(b.messages.length, 2);
});

test('a queued wait-only notice cannot borrow source references from a live loop', async t => {
  const a = await make(), b = await make();
  t.after(async () => { await a.shutdown(); await b.shutdown(); });
  const token = waitToken(await a.tool('LoopCreate', { trigger: 'review', prompt: 'inspect', recurring: true }), 'loop');
  a.events.emit('review'); await tick();
  assert.equal(a.messages.length, 1);
  const row = watch(4, token), local = watch(18, token, 't_abcdefghik');
  a.waits.push(row); a.changed(); // Pending catch-up, not a new fire.
  assert.equal(a.transfer('prepare', { to: b.id }).ok, true);
  b.waits.push(local);
  assert.equal(claim(b, a).ok, true);
  await b.settle(); await b.settle();
  assert.deepEqual(b.messages.map(m => [m.details.trigger, m.details.todoWaits]), [['todo:waits', [local]]]);
  b.events.emit('review'); await b.settle();
  assert.deepEqual(b.messages.map(m => m.details.todoWaits), [[local], [local, row]]);
});

test('a coordinator can hold delivery after claim without losing the pending notice', async t => {
  const a = await make(undefined, { busy: true }), b = await make();
  t.after(async () => { await a.shutdown(); await b.shutdown(); });
  await createLoop(a, 'held wake');
  a.events.emit('ready');
  const { transferId } = a.transfer('prepare', { to: b.id });
  const probes = [];
  const off = b.events.on('todo-monitor:before-delivery', q => {
    probes.push([q.v, q.sessionId]);
    q.defer = true;
  });
  assert.equal(claim(b, a, transferId).ok, true);
  await tick(); await b.settle();
  assert.equal(b.messages.length, 0, 'claim must not start a turn while the owner is fenced');
  assert.ok(probes.length > 0 && probes.every(([v, id]) => v === 1 && id === b.id));
  off();
  await b.settle(); await b.settle();
  assert.equal(b.messages.length, 1);
  assert.match(b.messages[0].content, /held wake/);
});

test('abort restores pending delivery and releases the original owner exactly once', async t => {
  const a = await make(undefined, { busy: true }), b = await make();
  t.after(async () => { await a.shutdown(); await b.shutdown(); });
  await createLoop(a); a.events.emit('ready');
  assert.equal(a.transfer('probe')?.active, true);
  const { transferId } = a.transfer('prepare', { to: b.id });
  await a.settle(); assert.equal(a.messages.length, 0);
  await assert.rejects(createLoop(a), /transfer|custody/i);
  assert.equal(a.transfer('abort', { transferId: randomUUID() }).ok, false);
  assert.equal(a.transfer('abort', { transferId }).ok, true);
  assert.equal(a.transfer('abort', { transferId }).ok, true);
  assert.equal(claim(b, a, transferId).ok, false);
  await a.settle(); await a.settle();
  assert.equal(a.messages.length, 1); assert.equal(b.messages.length, 0);
});

test('only timed dynamic wakes carry a due time, including a queued wake transferred before delivery', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: Date.UTC(2026, 11, 17, 6) });
  const a = await make(), b = await make(), fires = [];
  t.after(async () => { await a.shutdown(); await b.shutdown(); });
  a.events.on('loop:fire', event => fires.push(event));
  await a.tool('LoopCreate', { trigger: 'idle', triggerType: 'idle', prompt: 'iterate' });
  await a.settle();
  await a.tool('LoopUpdate', { id: '1', status: 'continue' });
  await a.settle(); await a.settle();
  assert.deepEqual(fires.map(event => 'dueAt' in event), [false, false]);
  await a.hook('agent_start');
  await a.tool('LoopUpdate', { id: '1', status: 'continue', nextInterval: '5m' });
  const dueAt = Date.now() + 300000;
  t.mock.timers.setTime(dueAt + 5000);
  await a.hook('turn_start');
  const offer = a.transfer('prepare', { to: b.id });
  t.mock.timers.setTime(dueAt + 10000);
  assert.equal(claim(b, a, offer.transferId).ok, true);
  await b.settle(); await b.settle();
  assert.equal(b.messages.length, 1);
  assert.equal(b.messages[0].details.timestamp, dueAt + 5000);
  assert.equal(b.messages[0].details.dueAt, dueAt);
  assert.ok(b.messages[0].content.includes(new Date(dueAt).toISOString()));
});

test('rotation needs shutdown target, previous session and transfer id; restores pending dynamic wake once', async t => {
  const a = await make(undefined, { busy: true });
  const to = randomUUID(), mode = 'rotate';
  const text = await a.tool('LoopCreate', { trigger: 'idle', triggerType: 'idle', prompt: 'iterate' });
  const token = waitToken(text, 'loop');
  const { transferId } = a.transfer('prepare', { mode });
  await a.shutdown({ reason: 'new', targetSessionFile: file(to) });
  const request = { from: a.id, mode, to, transferId };
  const wrong = await make(to, { start: { reason: 'new', previousSessionFile: file('wrong') } });
  assert.equal(wrong.transfer('claim', request).ok, false);
  await wrong.shutdown();
  const b = await make(to, { start: { reason: 'new', previousSessionFile: file(a.id) } });
  t.after(() => b.shutdown());
  assert.equal(b.transfer('claim', { ...request, transferId: undefined }).ok, false);
  assert.equal(b.transfer('claim', request).ok, true);
  await b.settle(); await b.settle();
  assert.equal(b.messages.length, 1);
  assert.equal(store(to).get('1').fireCount, 1);
  assert.ok((await b.tool('LoopList')).includes(token));
});

test('detached live command completes in limbo after Pi death; one durable adoption, no replay or stale owner', async t => {
  const from = randomUUID(), to = randomUUID();
  execFileSync(process.execPath, [...(source ? ['--experimental-transform-types'] : []), fileURLToPath(import.meta.url), '--source', from, to], { env: process.env, timeout: 6000 });
  const { output, prepared } = JSON.parse(readFileSync(join(home, 'offer')));
  writeFileSync(join(home, 'go'), 'go');
  const wait = waitToken(output, 'monitor');
  assert.equal(prepared.ok, true);
  assert.doesNotMatch(JSON.stringify(prepared), /runs|node -e/);
  await until(() => existsSync(join(home, 'runs')));
  await delay(250);
  const a = await make(from), b = await make(to, { waits: [watch(92, wait)] });
  t.after(async () => { await a.shutdown(); await b.shutdown(); });
  assert.equal(claim(b, a).ok, true);
  assert.equal(claim(b, a, prepared.transferId).ok, true);
  await until(() => b.messages.length > 0);
  await b.settle(); await a.settle();
  assert.equal(a.messages.length, 0); assert.equal(b.messages.length, 1);
  assert.match(b.messages[0].content, /finish once/);
  assert.match(b.messages[0].content, /#92.*t_abcdefghij/);
  const list = await b.tool('MonitorList');
  assert.match(list, /completed.*exit=0/); assert.match(list, /all done/);
  assert.ok(list.includes(wait));
  assert.equal(readFileSync(join(home, 'runs'), 'utf8'), 'x');
});

for (const mode of ['handover', 'rotate']) test(`${mode} claim before import delivers once, even across a journal recovery`, async t => {
  const a = await make(undefined, { busy: true }), to = randomUUID(), entries = [];
  t.after(() => a.shutdown());
  const token = waitToken(await createJob(a, { onDone: 'one receipt' }), 'monitor');
  const row = watch(4, token);
  a.waits.push({ ...row, subject: 'private subject' }, watch(7, `monitor:${randomUUID()}`, 't_unrelateda'),
    watch(8, `check ${token}`, 't_unrelatedb'), watch(9, token, ''), watch(10, token, 'invalid uid'));
  const offer = a.transfer('prepare', mode === 'rotate' ? { mode } : { mode, to });
  assert.equal(offer.ok, true);
  assert.doesNotMatch(JSON.stringify(offer), /t_abcdefghij|private subject/);
  assert.doesNotMatch(savedOffer(a.id), /private subject|t_unrelated|invalid uid/);
  const start = mode === 'rotate' ? { reason: 'new', previousSessionFile: file(a.id) } : undefined;
  if (start) await a.shutdown({ reason: 'new', targetSessionFile: file(to) });
  const b = await make(to, { start, entries, uncommitted: mode === 'rotate' });
  t.after(() => b.shutdown());
  const request = { mode, from: a.id, to, ...(start && { transferId: offer.transferId }) };
  assert.equal(b.transfer('claim', request).ok, true);
  await until(() => b.messages.length > 0); // Import is not a prerequisite for onDone.
  assert.equal(b.transfer('claim', request).transferId, offer.transferId);
  if (start) entries.push({ type: 'custom_message', ...b.messages[0] }); // crash before acknowledgement
  const owner = start ? await make(to, { entries }) : b;
  if (start) t.after(() => owner.shutdown());
  owner.waits.push({ ...row, id: 18 }); owner.changed(); owner.changed(); await owner.settle(); await owner.settle();
  const delivered = start ? [...b.messages, ...owner.messages] : owner.messages;
  assert.deepEqual(delivered.map(m => m.details.trigger.source ?? m.details.trigger), ['monitor:done']);
  assert.deepEqual(delivered[0].details.todoWaits, [row]);
  assert.match(delivered[0].content, /one receipt[\s\S]*source #4.*t_abcdefghij/);
  assert.equal(a.messages.length, 0);
  const before = owner.messages.length;
  owner.waits.push(watch(19, token, 't_newbinding')); owner.changed(); owner.changed(); await owner.settle(); await owner.settle();
  assert.equal(owner.messages.length, before + 1);
  assert.deepEqual(owner.messages.at(-1).details.todoWaits, [owner.waits[1]]);
});

test('a transferred queued completion uses local UIDs, not stale, rebound or cleared source waits', async t => {
  const a = await make(undefined, { busy: true }), b = await make(undefined, { busy: true });
  t.after(async () => { await a.shutdown(); await b.shutdown(); });
  const token = waitToken(await createJob(a, { onDone: 'queued receipt' }), 'monitor');
  await until(async () => (await a.tool('MonitorList')).includes('[completed]'));
  const rows = ['a', 'b', 'c', 'd', 'e'].map((suffix, i) => watch(i + 1, token, `t_abcdefghi${suffix}`));
  a.waits.push(...rows);
  assert.equal(a.transfer('prepare', { to: b.id }).ok, true);
  const renumbered = { ...rows[0], id: 70 };
  b.waits.push(renumbered, { ...rows[1], waitsOn: 'different wait' });
  b.changed([...b.waits, { uid: rows[2].uid, status: 'completed' }]); // cleared before claim
  assert.equal(claim(b, a).ok, true);
  b.waits.push(rows[3]); b.changed(); b.waits.pop(); b.changed(); // cleared before delivery
  b.events.emit('todo:changed', { v: 1, sessionId: a.id, tasks: [rows[4]] });
  const newer = await make(b.id, { waits: b.waits }); // no target change event replayed
  t.after(() => newer.shutdown());
  await newer.settle(); await newer.settle();
  assert.equal(newer.messages.length, 1);
  assert.deepEqual(newer.messages[0].details.todoWaits, [renumbered, rows[4]]);
});

test('transfer references never create a wait-only wake or survive an abort as a local wait', async t => {
  for (const abort of [false, true]) {
    const a = await make(undefined, { busy: true }), b = await make();
    t.after(async () => { await a.shutdown(); await b.shutdown(); });
    const token = waitToken(await createJob(a, abort ? { onDone: 'original owner' } : {}), 'monitor');
    const row = watch(6, token);
    a.waits.push(row);
    const { transferId } = a.transfer('prepare', { to: b.id });
    if (abort) {
      a.waits.length = 0;
      assert.equal(a.transfer('abort', { transferId }).ok, true);
      await until(async () => (await a.tool('MonitorList')).includes('[completed]'));
      await a.settle(); assert.deepEqual(a.messages.map(m => m.details.todoWaits), [[]]);
    } else {
      assert.equal(claim(b, a).ok, true);
      await until(async () => (await b.tool('MonitorList')).includes('[completed]'));
      await b.settle(); assert.equal(b.messages.length, 0);
      b.waits.push(row); b.changed(); await b.settle(); await b.settle();
      assert.deepEqual(b.messages.map(m => m.details.todoWaits), [[row]]);
    }
  }
});

test('monitor without onDone wakes on a late binding and ignores duplicate changes after restart', async t => {
  const a = await make(undefined, { busy: true });
  t.after(() => a.shutdown());
  const wait = waitToken(await createJob(a), 'monitor');
  await until(async () => (await a.tool('MonitorList')).includes('[completed]'));
  await a.settle(); assert.equal(a.messages.length, 0);
  a.waits.push(watch(7, wait)); a.changed(); await tick(); await a.settle();
  assert.equal(a.messages.length, 1);
  assert.match(a.messages[0].content, /#7.*t_abcdefghij/);
  const newer = await make(a.id, { waits: a.waits });
  t.after(() => newer.shutdown());
  a.changed(); newer.changed(); await newer.settle();
  assert.equal(newer.messages.length, 0);
});

test('a live successor observes the same execution; matching terminal events, onDone and todo share one wake', async t => {
  const a = await make(undefined, { busy: true }), b = await make(undefined, { busy: true });
  t.after(async () => { await a.shutdown(); await b.shutdown(); });
  const lifecycle = [];
  for (const owner of [a, b]) {
    for (const name of ['monitor:started', 'monitor:finished']) {
      owner.events.on(name, ({ monitorId, waitId }) => lifecycle.push([owner.id, name, monitorId, waitId]));
    }
  }
  const sideEffect = join(home, 'live');
  const command = `node -e 'const fs=require("node:fs");fs.appendFileSync("${sideEffect}","x");console.log("listening");setTimeout(()=>console.log("result"),2000)'`;
  const event = waitToken(await a.tool('LoopCreate', { trigger: 'monitor:done', prompt: 'finish event' }), 'loop');
  const wait = waitToken(await createJob(a, { command, onDone: 'finish task' }), 'monitor');
  await until(async () => (await a.tool('MonitorList')).includes('| listening'));
  const q = a.transfer('prepare', { to: b.id });
  assert.equal(q.ok, true);
  const lines = [];
  b.events.on('monitor:output', event => lines.push(event.line));
  b.waits.push(watch(5, wait), watch(6, event, 't_abcdefghik'));
  assert.equal(claim(b, a).ok, true);
  await a.shutdown();
  await tick();
  const live = await b.tool('MonitorList');
  assert.match(live, /\[running\]/);
  assert.doesNotMatch(live, /appendFileSync/);
  assert.match(await b.tool('MonitorUpdate', { monitorId: '1', message: 'continuing' }), /continuing/);
  await until(async () => (await b.tool('MonitorList')).includes('[completed]'));
  b.changed(); await b.settle(); await b.settle();
  assert.equal(b.messages.length, 1);
  for (const text of ['finish event', 'finish task', '#5', '#6']) assert.ok(b.messages[0].content.includes(text), text);
  assert.equal(readFileSync(sideEffect, 'utf8'), 'x');
  assert.deepEqual(lines, ['result']);
  assert.deepEqual(lifecycle, [
    [a.id, 'monitor:started', '1', wait],
    [b.id, 'monitor:finished', '1', wait],
  ]);
});

test('read-only receipt does not lose its guard on transfer, and cannot overwrite another schedule', async t => {
  const a = await make(undefined, { busy: true, guard: [] }), b = await make();
  const guard = [], c = await make(undefined, { guard });
  t.after(async () => { await a.shutdown(); await b.shutdown(); await c.shutdown(); });
  const token = waitToken(await a.tool('LoopCreate', { trigger: 'review', prompt: 'only inspect', readOnly: true }), 'loop');
  a.events.emit('review');
  const q = a.transfer('prepare', { to: b.id });
  assert.equal(claim(b, a).ok, false);
  assert.equal(a.transfer('abort', { transferId: q.transferId }).ok, true);
  await createLoop(c, 'do not overwrite');
  const next = a.transfer('prepare', { to: c.id });
  assert.notEqual(next.transferId, q.transferId);
  assert.equal(claim(c, a).ok, false);
  assert.match(await c.tool('LoopList'), /do not overwrite/);
  await c.tool('LoopDelete', { id: '1' });
  c.waits.push(watch(5, token));
  assert.equal(claim(c, a).ok, true);
  await c.settle(); await c.settle();
  assert.equal(c.messages.length, 1);
  assert.equal(guard.length, 1);
  assert.equal(c.messages[0].details.readOnly, true);
  assert.equal(store(c.id).list().length, 0);
});

test('a Pi crash before journal append retries the missing receipt; an appended receipt is never resent', async t => {
  for (const written of [false, true]) {
    const entries = [];
    const a = await make(undefined, { uncommitted: true, entries });
    const wait = waitToken(await createLoop(a), 'loop');
    a.waits.push(watch(1, wait));
    a.events.emit('ready'); await tick();
    assert.equal(a.messages.length, 1);
    assert.equal(a.transfer('probe').ok, false);
    if (written) entries.push({ type: 'custom_message', ...a.messages[0] });
    const b = await make(a.id, { entries, waits: a.waits });
    t.after(async () => { await a.shutdown(); await b.shutdown(); });
    assert.equal(a.transfer('probe'), undefined);
    await b.settle(); await b.settle();
    assert.equal(b.messages.length, written ? 0 : 1);
  }
});

test('transfer failure before claim restores a pending completed monitor even after the source runtime exits', async t => {
  const a = await make(undefined, { busy: true }), b = await make();
  const token = waitToken(await createJob(a, { onDone: 'finish on abort' }), 'monitor');
  await until(async () => (await a.tool('MonitorList')).includes('[completed]'));
  const { transferId } = a.transfer('prepare', { to: b.id });
  await a.shutdown();
  const replacement = await make(a.id, { waits: [watch(9, token)] });
  t.after(async () => { await replacement.shutdown(); await b.shutdown(); });
  assert.equal(replacement.transfer('abort', { transferId }).ok, true);
  assert.equal(claim(b, a, transferId).ok, false);
  await replacement.settle(); await replacement.settle();
  assert.equal(replacement.messages.length, 1);
  assert.match(replacement.messages[0].content, /finish on abort/);
  assert.match(replacement.messages[0].content, /#9/);
});

test('the runner enforces inactivity through handover and only its successor wakes on timeout', async t => {
  const a = await make(undefined, { busy: true }), b = await make(undefined, { busy: true });
  t.after(async () => { await a.shutdown(); await b.shutdown(); });
  const token = waitToken(await createJob(a, { command: `node -e 'setTimeout(()=>{},6000)'`, timeout: 500 }), 'monitor');
  const dir = join(home, '.pi', 'loops', 'monitor-v1', token.slice(8));
  if (process.platform !== 'win32') {
    assert.equal(statSync(dir).mode & 0o777, 0o700);
    assert.equal(statSync(join(dir, 'state')).mode & 0o777, 0o600);
  }
  const offer = a.transfer('prepare', { to: b.id });
  assert.equal(offer.ok, true);
  b.waits.push(watch(4, token));
  assert.equal(claim(b, a).ok, true);
  await until(async () => (await b.tool('MonitorList')).includes('reason=timeout'));
  await a.settle(); await b.settle(); await b.settle();
  assert.equal(b.messages.length, 1); assert.equal(a.messages.length, 0);
  assert.match(b.messages[0].content, /stopReason=timeout/);
  assert.match(b.messages[0].content, /#4.*t_abcdefghij/);
});

test('a stale runner ends as lost, without replay or a second wake on transfer and restart', async t => {
  const source = await make(undefined, { busy: true });
  const a = await make(undefined, { busy: true }), b = await make(undefined, { busy: true });
  t.after(async () => { await source.shutdown(); await a.shutdown(); await b.shutdown(); });
  const wait = waitToken(await createJob(source, { command: `printf x >> '${home}/once'`, onDone: 'check result' }), 'monitor');
  const state = join(jobPath(wait), 'state');
  const offer = source.transfer('prepare', { to: a.id });
  assert.equal(offer.ok, true);
  // Reproduce the exact disk state after losing a runner before the final
  // rename, without killing anything or leaving a process behind.
  await until(() => JSON.parse(readFileSync(state)).entry.status === 'completed');
  const terminal = readFileSync(state);
  const interrupted = JSON.parse(terminal);
  interrupted.entry.status = 'running';
  delete interrupted.entry.completedAt; delete interrupted.entry.exitCode;
  writeFileSync(state, JSON.stringify(interrupted));
  const old = (Date.now() - 120_000) / 1000;
  utimesSync(state, old, old);
  assert.equal(claim(a, source, offer.transferId).ok, true);
  assert.equal(a.transfer('probe').ok, false);
  await until(async () => (await a.tool('MonitorList')).includes('reason=lost'), 550);
  assert.match(await a.tool('MonitorList'), /may still be running/i);
  assert.equal(a.transfer('probe').ok, true);
  assert.equal(a.transfer('prepare', { to: b.id }).ok, true);
  // A late heartbeat or result cannot reverse the owner's decision.
  writeFileSync(state, terminal);
  b.waits.push(watch(78, wait));
  assert.equal(claim(b, a).ok, true);
  await b.settle(); await b.settle();
  assert.equal(source.messages.length, 0); assert.equal(a.messages.length, 0);
  assert.equal(b.messages.length, 1);
  assert.match(b.messages[0].content, /check result/);
  assert.match(b.messages[0].content, /may still be running/i);
  assert.match(b.messages[0].content, /#78.*t_abcdefghij/);
  const newer = await make(b.id, { waits: b.waits });
  t.after(() => newer.shutdown());
  await newer.settle(); assert.equal(newer.messages.length, 0);
  assert.match(await newer.tool('MonitorList'), /\[error\].*reason=lost/);
  assert.match(await newer.tool('MonitorStop', { monitorId: '1' }), /may still be running/i);
  assert.equal(readFileSync(join(home, 'once'), 'utf8'), 'x');
});

test('recovery skips removed handled files without dropping a pending wake or disabling loops', async t => {
  const a = await make(undefined, { busy: true });
  t.after(() => a.shutdown());
  const wait = waitToken(await createJob(a, { onDone: 'keep this receipt' }), 'monitor');
  await until(async () => (await a.tool('MonitorList')).includes('[completed]'));
  rmSync(jobPath(wait), { recursive: true }); // prior version quit between cleanup and checkpoint
  const b = await make(a.id);
  t.after(() => b.shutdown());
  await b.settle(); await b.settle();
  assert.equal(b.messages.length, 1);
  assert.match(b.messages[0].content, /keep this receipt/);
  assert.equal(await b.tool('MonitorList'), 'No monitors.');
  waitToken(await createLoop(b), 'loop');
  assert.equal(b.transfer('probe').ok, true);
});

test('an interrupted shutdown does not remove files still referenced by the active checkpoint', async t => {
  const a = await make(undefined, { busy: true });
  const running = waitToken(await createJob(a, { command: `node -e 'process.on("SIGTERM",()=>setTimeout(()=>process.exit(0),400));console.log("armed");setTimeout(()=>{},5000)'` }), 'monitor');
  const ended = waitToken(await createJob(a), 'monitor');
  await until(async () => { const list = await a.tool('MonitorList'); return list.includes('| armed') && list.includes('[completed]'); });
  const quit = a.shutdown();
  t.after(() => quit);
  await until(() => existsSync(join(jobPath(running), 'stop')));
  assert.equal(existsSync(jobPath(ended)), true);
  const b = await make(a.id, { busy: true });
  t.after(() => b.shutdown());
  await quit;
  assert.equal(existsSync(jobPath(ended)), true);
  waitToken(await createLoop(b), 'loop');
  assert.equal(b.transfer('probe').ok, true);
});

test('one failed stop preserves its identity while checkpointing and cleaning the rest', async t => {
  const a = await make(undefined, { busy: true });
  const ended = waitToken(await createJob(a), 'monitor');
  await until(async () => (await a.tool('MonitorList')).includes('[completed]'));
  const unconfirmed = waitToken(await createJob(a), 'monitor');
  const state = join(jobPath(unconfirmed), 'state');
  const { transferId } = a.transfer('prepare', { to: randomUUID() });
  await until(() => JSON.parse(readFileSync(state)).entry.status === 'completed');
  const terminal = readFileSync(state);
  assert.equal(a.transfer('abort', { transferId }).ok, true);
  rmSync(state); // runner died, no terminal state visible at shutdown
  await a.shutdown();
  assert.equal(existsSync(jobPath(ended)), false);
  writeFileSync(state, terminal);
  const b = await make(a.id, { busy: true });
  t.after(() => b.shutdown());
  await until(async () => (await b.tool('MonitorList')).includes('[completed]'));
  const list = await b.tool('MonitorList');
  assert.ok(list.includes(unconfirmed) && !list.includes(ended));
  assert.equal(b.transfer('probe').ok, true);
});

test('a quit stops the command and cleans up private files', async () => {
  const a = await make(undefined, { busy: true });
  const wait = waitToken(await createJob(a, { command: `node -e 'setTimeout(()=>{},6000)'` }), 'monitor');
  assert.equal(existsSync(jobPath(wait)), true);
  await a.shutdown({ reason: 'quit' });
  assert.equal(existsSync(jobPath(wait)), false);
  assert.equal(a.messages.length, 0);
  assert.equal(a.transfer('probe'), undefined);
});

test('a reload keeps the command running once, with its wait id, onDone and one wake', async t => {
  const id = randomUUID(), entries = [], runs = join(home, 'reload-runs'), go = join(home, 'reload-go');
  const command = `node -e 'const fs=require("node:fs");fs.appendFileSync("${runs}","x");const t=setInterval(()=>{if(fs.existsSync("${go}")){clearInterval(t);console.log("all done")}},25);setTimeout(()=>process.exit(1),9000).unref()'`;
  const a = await make(id, { entries });
  const wait = waitToken(await createJob(a, { command, onDone: 'finish once' }), 'monitor');
  await until(() => existsSync(runs));
  const probe = {}; a.events.emit('todo-monitor:reload', probe);
  assert.deepEqual(probe.out, { ok: true, keeps: true });
  await a.shutdown({ reason: 'reload' });
  assert.equal(existsSync(jobPath(wait)), true);
  assert.equal(a.transfer('probe'), undefined);
  const b = await make(id, { entries, start: { reason: 'reload' } });
  t.after(() => b.shutdown());
  const list = await b.tool('MonitorList');
  assert.ok(list.includes(wait)); assert.match(list, /running/);
  assert.equal(b.messages.length, 0);
  writeFileSync(go, 'go');
  await until(() => b.messages.length > 0);
  await b.settle(); await delay(300);
  assert.equal(b.messages.length, 1); assert.equal(a.messages.length, 0);
  assert.match(b.messages[0].content, /finish once/);
  assert.equal(readFileSync(runs, 'utf8'), 'x');
});

test('a command that ends while pi reloads wakes the session once afterwards', async t => {
  const id = randomUUID(), entries = [];
  const a = await make(id, { entries });
  const wait = waitToken(await createJob(a, { command: `node -e 'setTimeout(()=>{},400)'`, onDone: 'look at it' }), 'monitor');
  await a.shutdown({ reason: 'reload' });
  await delay(1200);
  const b = await make(id, { entries, start: { reason: 'reload' } });
  t.after(() => b.shutdown());
  await until(() => b.messages.length > 0);
  await b.settle(); await delay(300);
  assert.equal(b.messages.length, 1);
  assert.ok((await b.tool('MonitorList')).includes(wait));
});

test('a failed send stays pending across transfer; a stop refuses a transfer until reaped', async t => {
  const a = await make(undefined, { failSend: true }), b = await make();
  t.after(async () => { await a.shutdown(); await b.shutdown(); });
  await createJob(a, { command: `node -e 'setTimeout(()=>{},6000)'` });
  const stopping = a.tool('MonitorStop', { monitorId: '1' });
  const blocked = a.transfer('probe');
  assert.equal(blocked.ok, false);
  assert.match(blocked.unresolved.join(' '), /stopping/);
  await stopping;
  await createLoop(a, 'recover me'); a.events.emit('ready'); await tick();
  assert.equal(a.messages.length, 0);
  assert.equal(a.transfer('prepare', { to: b.id }).ok, true);
  assert.equal(claim(b, a).ok, true);
  await b.settle(); await b.settle();
  assert.equal(b.messages.length, 1);
  assert.match(b.messages[0].content, /recover me/);
});

test('manual stop and queued completion dismissal suppress later notifications', async t => {
  const a = await make(undefined, { busy: true });
  t.after(() => a.shutdown());
  const wait = waitToken(await createJob(a, { onDone: 'do not wake' }), 'monitor');
  await until(async () => (await a.tool('MonitorList')).includes('[completed]'));
  assert.match(await a.tool('MonitorStop', { monitorId: '1' }), /dismissed/);
  a.waits.push(watch(7, wait)); a.changed();
  await createJob(a, { command: `node -e 'setTimeout(()=>{},5000)'`, onDone: 'manual stop' });
  assert.match(await a.tool('MonitorStop', { monitorId: '2' }), /stopped/);
  await a.settle(); await a.settle();
  assert.equal(a.messages.length, 0);
});

test('starting a command wakes nobody: the tool already answered', async t => {
  const a = await make(undefined, { busy: true });
  t.after(() => a.shutdown());
  const output = await createJob(a, { command: gate });
  assert.match(output, /^Monitor #1 started/);
  await a.settle();
  assert.deepEqual(a.messages, []);
});

/** A pi that is killed with these monitors running, and what is left of it. */
function killed(...jobs) {
  const id = randomUUID();
  const { signal } = spawnSync(process.execPath, [...(source ? ['--experimental-transform-types'] : []), fileURLToPath(import.meta.url), '--dies', id, JSON.stringify(jobs)], { env: process.env, timeout: 15000 });
  assert.equal(signal, 'SIGKILL');
  return { id, waits: JSON.parse(readFileSync(join(home, `died-${id}`))).map(text => waitToken(text, 'monitor')) };
}
/** Runs until the test lets it end. It gives up by itself, so that nothing is left behind. */
const waitsFor = (name, then = '') => `n=0; while [ ! -e '${home}/${name}' ] && [ $n -lt 400 ]; do sleep 0.05; n=$((n+1)); done; ${then}`;
const letEnd = name => writeFileSync(join(home, name), '');
const jobState = wait => join(jobPath(wait), 'state');
const over = wait => until(() => JSON.parse(readFileSync(jobState(wait))).entry.status !== 'running');
/** Without `-wal` and `-shm`: SQLite touches both for any reader. */
const everyFile = () => Object.fromEntries(readdirSync(join(home, '.pi', 'loops'), { recursive: true, withFileTypes: true })
  .filter(f => f.isFile() && !/-(?:wal|shm)$/.test(f.name)).map(f => join(f.parentPath, f.name)).sort().map(path => [path, `${statSync(path).mtimeMs} ${readFileSync(path).toString('base64')}`]));

test('after a kill the result of a finished monitor is found from outside, which changes nothing; the reopened session gets it once', async t => {
  const { id, waits: [wait] } = killed({ command: waitsFor('end-1', 'exit 3'), onDone: 'read the result', description: 'unit tests' });
  assert.deepEqual(pendingMonitorWakes(id), [], 'it still runs');
  const began = Date.now();
  letEnd('end-1');
  await over(wait);
  const before = everyFile(), found = pendingMonitorWakes(id);
  assert.deepEqual(everyFile(), before, 'the look writes nothing');
  assert.equal(found.length, 1);
  const { at, ...rest } = found[0];
  assert.deepEqual(rest, { waitId: wait, monitorId: '1', description: 'unit tests', ended: 'error', exitCode: 3 });
  assert.ok(at >= began && at <= Date.now());
  assert.deepEqual(pendingMonitorWakes(id), found, 'no lease was taken and no wake used up');

  writeFileSync(file(id), '{"type":"session"}\n');
  const entries = [], a = await make(id, { entries });
  t.after(() => a.shutdown());
  await until(() => a.messages.length > 0);
  await a.settle(); await a.settle(); await delay(400);
  assert.equal(a.messages.length, 1);
  assert.match(a.messages[0].content, /read the result[\s\S]*exitCode=3/);
  // The record can still list a wake that pi has already written down. The transcript decides.
  writeFileSync(file(id), ['{"type":"session"}', ...entries.map(e => JSON.stringify(e)), JSON.stringify({ type: 'message', text: 'x'.repeat(3_000_000) })].join('\n') + '\n');
  assert.deepEqual(pendingMonitorWakes(id), []);
});

test('a killed runner reads as lost once its heartbeat is a minute old', { skip: process.platform === 'win32' }, async () => {
  const pid = name => Number(readFileSync(join(home, name), 'utf8'));
  // The shell is the leader of its own group, and the runner is its parent.
  const command = name => `echo $PPID > '${home}/${name}-runner'; echo $$ > '${home}/${name}-shell'; ${waitsFor('never')}`;
  const { id, waits } = killed({ command: command('a'), onDone: 'after a' }, { command: command('b'), onSignal: 'after b', timeout: 60_000 }, { command: command('c'), timeout: 60_000 });
  for (const name of ['a', 'b', 'c']) {
    await until(() => existsSync(join(home, `${name}-shell`)) && pid(`${name}-shell`) > 0);
    process.kill(pid(`${name}-runner`), 'SIGKILL');
    process.kill(-pid(`${name}-shell`), 'SIGKILL');
  }
  assert.deepEqual(pendingMonitorWakes(id), [], 'a fresh heartbeat may still be followed by another');
  const old = Math.floor(Date.now() / 1000) - 120;
  for (const wait of waits) utimesSync(jobState(wait), old, old);
  assert.deepEqual(pendingMonitorWakes(id), [
    { waitId: waits[0], monitorId: '1', ended: 'lost', at: old * 1000 },
    { waitId: waits[1], monitorId: '2', ended: 'lost', at: old * 1000 },
  ], 'nobody asked to be woken by the third');
});

test('only a wake that was asked for counts: not a silent monitor, an ended signal subscription, or a stopped command', async () => {
  const { id, waits } = killed({ command: waitsFor('end-2') }, { command: waitsFor('end-2'), onSignal: 'a signal' }, { command: waitsFor('end-2', 'exit 0'), onDone: 'stopped by hand' });
  writeFileSync(join(jobPath(waits[2]), 'stop'), 'true');
  await over(waits[2]);
  letEnd('end-2');
  await over(waits[0]); await over(waits[1]);
  assert.deepEqual(pendingMonitorWakes(id), []);
});

test('a wake in the outbox counts until the transcript holds it; a clean quit and a transfer leave none', async t => {
  const a = await make(undefined, { busy: true });
  t.after(() => a.shutdown());
  const wait = waitToken(await createJob(a, { onDone: 'busy at the end', description: 'short job' }), 'monitor');
  await until(async () => (await a.tool('MonitorList')).includes('[completed]'));
  assert.equal(pendingMonitorWakes(a.id), 'unknown', 'no transcript to compare with');
  writeFileSync(file(a.id), '{"type":"session"}\n');
  const [found, ...more] = pendingMonitorWakes(a.id);
  assert.deepEqual(more, []);
  assert.equal(found.waitId, wait); assert.equal(found.ended, 'completed'); assert.equal(found.exitCode, 0); assert.equal(found.description, 'short job');
  // pi died after it wrote the wake down and before the record was saved: the record still lists it.
  const db = new DatabaseSync(join(home, '.pi', 'loops', 'monitor-v1', 'custody.sqlite'), { readOnly: true });
  const { noticeId } = JSON.parse(db.prepare('SELECT work FROM owners WHERE id=?').get(a.id).work).notifications.pending[0];
  db.close();
  assert.ok(noticeId);
  const transcript = (...noticeIds) => writeFileSync(file(a.id), ['{"type":"session"}', JSON.stringify({ type: 'custom_message', customType: 'pi-loop-monitor', details: { noticeIds } }), JSON.stringify({ type: 'message', text: 'x'.repeat(3_000_000) })].join('\n') + '\n');
  transcript(randomUUID());
  assert.deepEqual(pendingMonitorWakes(a.id), [found], 'another wake was written down');
  transcript(randomUUID(), noticeId);
  assert.deepEqual(pendingMonitorWakes(a.id), []);
  writeFileSync(file(a.id), '{"type":"session"}\n');
  assert.equal(a.transfer('prepare', { to: randomUUID() }).ok, true);
  assert.deepEqual(pendingMonitorWakes(a.id), []);
  const b = await make(undefined, { busy: true });
  await createJob(b, { onDone: 'never read' });
  await until(async () => (await b.tool('MonitorList')).includes('[completed]'));
  await b.shutdown();
  assert.deepEqual(pendingMonitorWakes(b.id), []);
});

test('no record is no wake; a record that cannot be read is unknown', async () => {
  assert.deepEqual(pendingMonitorWakes(randomUUID()), []);
  assert.equal(pendingMonitorWakes('../other'), 'unknown');
  const { id, waits: [wait] } = killed({ command: waitsFor('end-3'), onDone: 'unreadable' });
  letEnd('end-3');
  await over(wait);
  assert.equal(pendingMonitorWakes(id).length, 1);
  const state = readFileSync(jobState(wait));
  writeFileSync(jobState(wait), '{');
  assert.equal(pendingMonitorWakes(id), 'unknown');
  writeFileSync(jobState(wait), state);
  writeFileSync(resolveLoopStorePath(id), '{');
  assert.equal(pendingMonitorWakes(id), 'unknown');
  assert.equal(readFileSync(resolveLoopStorePath(id), 'utf8'), '{', 'a damaged file is left for its owner');
});
