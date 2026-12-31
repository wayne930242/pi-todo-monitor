// A busy or failing custody database: pi lives, and each wake arrives exactly once.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { spawn } from 'node:child_process';
import { existsSync, readFileSync, statSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { DatabaseSync, StatementSync } from 'node:sqlite';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

// Under WAL a writer never blocks a reader, so the reads that ended pi need the
// rollback journal: the state of a file whose switch was refused as busy.
let refuseWal = true;
const locked = (errcode = 5, message = 'database is locked') => Object.assign(new Error(message), { code: 'ERR_SQLITE_ERROR', errcode });
let failing, afterRead, afterWrite, sqliteVersion;
for (const [type, name] of [[DatabaseSync, 'exec'], [DatabaseSync, 'prepare'], [StatementSync, 'run'], [StatementSync, 'get']]) {
  const original = type.prototype[name];
  type.prototype[name] = function (...args) {
    if (refuseWal && typeof args[0] === 'string' && /journal_mode\s*=\s*wal/i.test(args[0])) throw locked();
    if (failing && this !== failing.except) throw locked(...failing.error);
    if (sqliteVersion && name === 'prepare') args[0] = args[0].replace('sqlite_version()', `'${sqliteVersion}'`);
    const result = original.apply(this, args);
    if (name === 'run' && afterWrite) { const act = afterWrite; afterWrite = undefined; act(); }
    if (name === 'get' && afterRead) { const act = afterRead; afterRead = undefined; act(); }
    return result;
  };
}
const beats = [];
const realInterval = globalThis.setInterval;
globalThis.setInterval = (fn, ms, ...rest) => { if (ms === 30_000) beats.push(fn); return realInterval(fn, ms, ...rest); };

const { child, claim, createJob, createLoop, file, home, jobPath, make, pendingMonitorWakes, source, store, tick, until, waitToken } = await import('./harness.mjs');
const database = join(home, '.pi', 'loops', 'monitor-v1', 'custody.sqlite');
const PLAIN = /database (is|has been) busy|did not answer/i;
const held = new Set();
/** Hold the database from another connection until release() is called. */
function hold(sql = 'BEGIN EXCLUSIVE') {
  const db = new DatabaseSync(database);
  db.exec('PRAGMA busy_timeout=5000');
  db.exec(sql);
  const release = () => { if (held.delete(release)) { db.exec('COMMIT'); db.close(); } };
  held.add(release);
  return release;
}
/** Give the database back before the sessions close, whatever the test did. */
function closing(t, ...sessions) {
  t.after(async () => {
    failing = afterRead = afterWrite = undefined;
    for (const release of held) release();
    for (const session of sessions) await session.shutdown();
  });
}
const row = (sql, ...args) => {
  const db = new DatabaseSync(database, { readOnly: true });
  try { db.exec('PRAGMA busy_timeout=5000'); return db.prepare(sql).get(...args); } finally { db.close(); }
};
const saved = id => JSON.parse(row('SELECT work FROM owners WHERE id=?', id).work ?? 'null');
const sleeper = (ms, file) => `node -e 'require("node:fs").appendFileSync("${file ?? '/dev/null'}","x");setTimeout(()=>{},${ms})'`;
const state = wait => JSON.parse(readFileSync(join(jobPath(wait), 'state'))).entry.status;
/** No second wake may follow the first one. */
async function exactly(p, count) {
  await until(() => p.messages.length >= count);
  await p.settle(); await p.settle(); await delay(400); await p.settle();
  assert.equal(p.messages.length, count);
}

if (child) {
  // A stand-in for pi: an uncaught error ends it, as it ended the real ones.
  const a = await make(process.argv[3]);
  await createJob(a, { command: sleeper(1000), onDone: 'child finished' });
  await createLoop(a, 'child event');
  writeFileSync(join(home, 'child-up'), '');
  await until(() => existsSync(join(home, 'child-held')));
  a.events.emit('ready');
  for (const beat of beats) beat();
  await a.hook('turn_start'); await a.hook('agent_settled');
  await until(async () => { await a.settle(); return a.messages.length >= 2; }, 600);
  await a.settle(); await delay(600); await a.settle();
  writeFileSync(join(home, 'child-result'), JSON.stringify(a.messages.map(m => m.content)));
  process.exit(0);
}

test('a pi process outlives a database locked for longer than any wait', { timeout: 60000 }, async t => {
  const run = spawn(process.execPath, [...(source ? ['--experimental-transform-types'] : []), fileURLToPath(import.meta.url), '--live', randomUUID()],
    { env: process.env, stdio: ['ignore', 'ignore', 'pipe'] });
  t.after(() => run.kill());
  closing(t);
  let errors = '';
  run.stderr.on('data', data => { errors += data; });
  const ended = new Promise(resolve => run.on('exit', resolve));
  await until(() => existsSync(join(home, 'child-up')), 600);
  const release = hold();
  writeFileSync(join(home, 'child-held'), '');
  await Promise.race([ended, delay(5000)]);
  release();
  assert.equal(await ended, 0, errors);
  const contents = JSON.parse(readFileSync(join(home, 'child-result')));
  assert.equal(contents.length, 2);
  for (const text of ['child finished', 'child event']) assert.equal(contents.filter(c => c.includes(text)).length, 1, text);
});

test('ticks give up fast, back off, and a monitor that finished during the lock wakes once', async t => {
  const a = await make();
  closing(t, a);
  const wait = waitToken(await createJob(a, { command: sleeper(300), onDone: 'finish once' }), 'monitor');
  const release = hold();
  let last = performance.now(), worst = 0, stalled = 0;
  const probe = realInterval(() => {
    const now = performance.now(), gap = now - last - 20;
    last = now; worst = Math.max(worst, gap); if (gap > 60) stalled += gap;
  }, 20);
  await delay(2500);
  clearInterval(probe);
  assert.equal(state(wait), 'completed');
  assert.equal(a.messages.length, 0);
  release();
  await exactly(a, 1);
  assert.match(a.messages[0].content, /finish once/);
  assert.ok(worst < 1000, `one tick blocked pi for ${worst} ms`);
  assert.ok(stalled < 1500, `ticks blocked pi for ${stalled} of 2500 ms`);
  assert.deepEqual(a.notes, [], 'a short stall says nothing');
});

test('a look from outside waits for no lock and answers unknown on every fault', async t => {
  const a = await make(undefined, { busy: true });
  closing(t, a);
  await createJob(a, { onDone: 'not read yet' });
  await until(() => saved(a.id).notifications.pending.length > 0);
  writeFileSync(file(a.id), '{}\n');
  assert.equal(pendingMonitorWakes(a.id).length, 1);
  const release = hold(), began = performance.now();
  assert.equal(pendingMonitorWakes(a.id), 'unknown');
  const took = performance.now() - began;
  release();
  assert.ok(took < 1000, `it waited ${took} ms`);
  for (const error of [[11, 'malformed'], [13, 'full'], [26, 'not a database']]) {
    failing = { error };
    assert.equal(pendingMonitorWakes(a.id), 'unknown', error[1]);
  }
  failing = undefined;
  assert.equal(pendingMonitorWakes(a.id).length, 1);
});

test('the heartbeat, a due schedule, an event and an ending turn survive the lock; each fires once after it', async t => {
  beats.length = 0;
  const a = await make();
  closing(t, a);
  await a.tool('LoopCreate', { trigger: '5m', prompt: 'scheduled', maxFires: 1 });
  await createLoop(a, 'on event');
  await a.tool('LoopCreate', { trigger: 'hybrid cron:1h event:both', triggerType: 'hybrid', prompt: 'debounced', debounceMs: 1500, recurring: true });
  a.events.emit('both'); // The first fire opens the debounce window.
  await exactly(a, 1);
  a.events.emit('both');
  await tick();
  t.mock.timers.enable({ apis: ['Date'], now: Date.now() });
  const release = hold();
  t.mock.timers.setTime(Date.now() + 11 * 60_000);
  assert.equal(beats.length, 1);
  beats[0]();
  a.events.emit('ready');
  a.changed([]);
  await a.hook('turn_start'); await a.hook('agent_settled');
  await delay(1800); // Past the end of the debounce window.
  assert.equal(a.messages.length, 1);
  assert.equal(store(a.id).list().length, 3, 'nothing was used up while ownership was unknown');
  release();
  await until(async () => { await a.settle(); return a.messages.length >= 4; });
  await exactly(a, 4);
  for (const text of ['scheduled', 'on event']) assert.equal(a.messages.filter(m => m.content.includes(text)).length, 1, text);
  assert.equal(a.messages.filter(m => m.content.includes('debounced')).length, 2);
});

test('a displaced runtime delivers nothing after the lock; its successor wakes once', async t => {
  const a = await make(undefined, { busy: true });
  closing(t, a);
  await createJob(a, { command: sleeper(200), onDone: 'one owner' });
  await createLoop(a, 'stale event');
  const release = hold();
  await delay(700);
  a.events.emit('ready');
  release();
  const b = await make(a.id);
  closing(t, b);
  await exactly(b, 1);
  assert.match(b.messages[0].content, /one owner/);
  await a.settle(); await delay(500); await a.settle();
  assert.equal(a.messages.length, 0);
});

test('a runtime displaced between its read and its fire leaves the loop to the new owner', async t => {
  beats.length = 0;
  const a = await make();
  closing(t, a);
  await a.tool('LoopCreate', { trigger: '5m', prompt: 'one shot', recurring: false });
  t.mock.timers.enable({ apis: ['Date'], now: Date.now() });
  t.mock.timers.setTime(Date.now() + 11 * 60_000);
  const other = new DatabaseSync(database);
  afterRead = () => { other.prepare("UPDATE owners SET lease='other' WHERE id=?").run(a.id); other.close(); };
  beats[0]();
  assert.equal(afterRead, undefined);
  await tick();
  assert.equal(a.messages.length, 0);
  assert.deepEqual(store(a.id).list().map(loop => [loop.status, loop.fireCount ?? 0]), [['active', 0]]);
});

test('tools and transfers fail with a plain sentence and never start a command twice', { timeout: 60000 }, async t => {
  const a = await make(undefined, { busy: true }), b = await make();
  closing(t, a, b);
  const runs = join(home, 'tool-runs');
  const release = hold();
  const answer = p => p.then(text => text, error => error.message);
  for (const [name, args] of [['MonitorCreate', { command: sleeper(100, runs) }], ['LoopCreate', { trigger: 'x', prompt: 'y' }], ['MonitorStop', { monitorId: '1' }]]) {
    const text = await answer(a.tool(name, args));
    assert.match(text, PLAIN, name); assert.doesNotMatch(text, /locked|sqlite/i, name);
  }
  const refused = a.transfer('prepare', { to: b.id });
  assert.equal(refused?.ok, false);
  release();
  await delay(600);
  assert.equal(existsSync(runs), false);
  assert.equal(store(a.id).list().length, 0);
  assert.match(await createJob(a, { command: sleeper(100, runs) }), /^Monitor #\d+ started/);
  await until(() => existsSync(runs));
  await delay(400);
  assert.equal(readFileSync(runs, 'utf8'), 'x');
});

test('a loop whose deletion was refused still fires', async t => {
  const a = await make();
  closing(t, a);
  await createLoop(a, 'still armed');
  const release = hold();
  await assert.rejects(a.tool('LoopDelete', { id: '1' }), PLAIN);
  release();
  a.events.emit('ready');
  await exactly(a, 1);
});

test('events of one loop held during the lock are replayed as one fire', async t => {
  const a = await make();
  closing(t, a);
  await a.tool('LoopCreate', { trigger: 'ready', prompt: 'first', recurring: true, maxFires: 3 });
  await a.tool('LoopCreate', { trigger: 'ready', prompt: 'second', recurring: true });
  const fires = [];
  a.events.on('loop:fire', event => fires.push(event.loopId));
  const release = hold();
  for (let i = 0; i < 25; i++) { a.events.emit('ready', { i }); a.changed([]); }
  release();
  await until(async () => { await a.settle(); return a.messages.length >= 2; });
  await exactly(a, 2);
  assert.deepEqual(fires.sort(), ['1', '2']);
  assert.deepEqual(store(a.id).list().map(loop => loop.fireCount), [1, 1]);
});

test('a loop that listens to loop:fire stops at its limit', async t => {
  const a = await make();
  closing(t, a);
  await a.tool('LoopCreate', { trigger: 'loop:fire', prompt: 'echo', recurring: true, maxFires: 3 });
  await a.tool('LoopCreate', { trigger: 'ready', prompt: 'starter', recurring: true });
  let fires = 0;
  a.events.on('loop:fire', () => { fires++; });
  a.events.emit('ready');
  assert.equal(fires, 4);
  await until(() => store(a.id).list().length === 1);
});

test('an event during a reload that cannot open the database is kept', { timeout: 60000 }, async t => {
  const a = await make();
  closing(t, a);
  await createLoop(a, 'event after reload');
  await a.shutdown({ reason: 'reload' });
  const release = hold();
  const b = await make(a.id, { start: { reason: 'reload' } });
  closing(t, b);
  b.events.emit('ready');
  release();
  await exactly(b, 1);
  assert.match(b.messages[0].content, /event after reload/);
});

test('a rotation outlasts a lock of a few seconds; past that the source says how to undo it', { timeout: 60000 }, async t => {
  for (const lasting of [false, true]) {
    const a = await make(), to = randomUUID();
    closing(t, a);
    await createLoop(a, 'rotated');
    const { transferId } = a.transfer('prepare', { mode: 'rotate' });
    const release = hold();
    if (!lasting) setTimeout(release, 4000);
    await a.shutdown({ reason: 'new', targetSessionFile: file(to) });
    release();
    const b = await make(to, { start: { reason: 'new', previousSessionFile: file(a.id) } });
    closing(t, b);
    assert.equal(b.transfer('claim', { mode: 'rotate', from: a.id, to, transferId }).ok, !lasting);
    if (!lasting) { assert.deepEqual(a.notes, []); continue; }
    assert.match(a.notes.join(), /reopen/i);
    assert.match(a.notes.join(), /abort/i);
    const again = await make(a.id);
    closing(t, again);
    assert.equal(again.transfer('abort', { mode: 'rotate', transferId }).ok, true);
    again.events.emit('ready');
    await exactly(again, 1);
  }
});

for (const [code, text] of [[11, 'database disk image is malformed'], [26, 'file is not a database']]) {
  test(`${text}: said at once, and not as busy`, async t => {
    const a = await make();
    closing(t, a);
    t.mock.timers.enable({ apis: ['Date'], now: Date.now() });
    failing = { error: [5, 'database is locked'] };
    await assert.rejects(a.tool('MonitorList'), PLAIN);
    t.mock.timers.setTime(Date.now() + 61_000);
    await assert.rejects(a.tool('MonitorList'), PLAIN);
    assert.equal(a.notes.length, 1, 'said as busy first');
    a.notes.length = 0;
    failing = { error: [code, text] };
    await assert.rejects(a.tool('MonitorList'), /damaged/);
    assert.equal(a.notes.length, 1);
    await delay(600);
    assert.equal(a.notes.length, 1);
    const answer = await a.tool('MonitorList').catch(error => error.message);
    for (const said of [a.notes[0], answer]) {
      assert.match(said, /damaged/); assert.doesNotMatch(said, /busy|try again in a moment/);
    }
  });
}

test('an event caught by the lock is part of the next transfer', async t => {
  const a = await make(undefined, { busy: true }), b = await make();
  closing(t, a, b);
  await createLoop(a, 'moves along');
  const release = hold();
  a.events.emit('ready');
  release();
  assert.equal(a.transfer('prepare', { to: b.id }).ok, true);
  assert.equal(claim(b, a).ok, true);
  await exactly(b, 1);
  assert.match(b.messages[0].content, /moves along/);
  assert.equal(a.messages.length, 0);
});

test('an outage of a minute is said once, and once more only for the next one', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: Date.now() });
  const a = await make();
  closing(t, a);
  await createJob(a, { command: sleeper(20000), timeout: 0 });
  for (const round of [1, 2]) {
    const release = hold();
    await delay(600);
    assert.equal(a.notes.length, round - 1);
    t.mock.timers.setTime(Date.now() + 61_000);
    await until(() => a.notes.length === round);
    await delay(1500);
    assert.equal(a.notes.length, round);
    assert.match(a.notes.at(-1), PLAIN);
    release();
    await until(async () => { try { await a.tool('MonitorList'); return true; } catch { return false; } });
    await delay(300);
  }
});

test('a session that starts during the lock picks its work up when the lock ends', { timeout: 60000 }, async t => {
  const a = await make(undefined, { busy: true });
  closing(t, a);
  const wait = waitToken(await createJob(a, { command: sleeper(500), onDone: 'after a restart' }), 'monitor');
  await a.shutdown({ reason: 'reload' });
  const release = hold();
  const b = await make(a.id, { start: { reason: 'reload' } });
  closing(t, b);
  await assert.rejects(b.tool('MonitorList'), PLAIN);
  release();
  await exactly(b, 1);
  assert.match(b.messages[0].content, /after a restart/);
  assert.ok((await b.tool('MonitorList')).includes(wait));
});

test('a session that ends during the lock leaves its command and its wake to the next one', { timeout: 60000 }, async t => {
  for (const reason of ['reload', 'quit']) {
    const a = await make(undefined, { busy: true }), runs = join(home, `end-${reason}`);
    closing(t, a);
    await createJob(a, { command: sleeper(1500, runs), onDone: 'still mine' });
    await until(() => existsSync(runs));
    const release = hold();
    await a.shutdown({ reason });
    release();
    const b = await make(a.id, { start: { reason } });
    closing(t, b);
    await exactly(b, 1);
    assert.match(b.messages[0].content, /still mine/);
    assert.match(b.messages[0].content, /status=completed/);
    assert.equal(a.messages.length, 0);
    assert.equal(readFileSync(runs, 'utf8'), 'x');
  }
});

test('a session that this pi leaves during the lock is free for another process after it', async t => {
  const a = await make();
  closing(t, a);
  const release = hold();
  await a.shutdown({ reason: 'resume' });
  release();
  assert.ok(row('SELECT lease FROM owners WHERE id=?', a.id).lease);
  await until(() => row('SELECT lease FROM owners WHERE id=?', a.id).lease === null, 400);
});

for (const [name, ...error] of [['disk I/O error', 10, 'disk I/O error'], ['database or disk is full', 13, 'database or disk is full']]) {
  test(`${name}: nothing thrown, one wake afterwards`, async t => {
    const a = await make();
    closing(t, a);
    await createJob(a, { command: sleeper(200), onDone: 'after the fault' });
    await createLoop(a, 'fault event');
    failing = { error };
    a.events.emit('ready');
    await a.hook('turn_start'); await a.hook('agent_settled');
    await delay(800);
    assert.equal(a.messages.length, 0);
    failing = undefined;
    await until(async () => { await a.settle(); return a.messages.length >= 2; });
    await exactly(a, 2);
  });
}

// From here on the file is WAL, for good: reads go on and only writes are refused.
test('the first start switches to WAL privately; a runtime already connected keeps working', async t => {
  const old = new DatabaseSync(database); // As 0.2.0 and 0.3.0 open it.
  t.after(() => old.close());
  old.exec('PRAGMA busy_timeout=3000; PRAGMA synchronous=FULL');
  assert.equal(old.prepare('PRAGMA journal_mode').get().journal_mode, 'delete');
  old.prepare("INSERT INTO owners(id, lease) VALUES ('old', 'l1')").run();
  refuseWal = false;
  sqliteVersion = '3.50.4'; // Can corrupt a file in WAL mode, so it does not switch one.
  await (await make()).shutdown();
  sqliteVersion = undefined;
  assert.equal(row('PRAGMA journal_mode').journal_mode, 'delete');
  const a = await make();
  closing(t, a);
  assert.equal(row('PRAGMA journal_mode').journal_mode, 'wal');
  await createLoop(a);
  a.events.emit('ready');
  await exactly(a, 1);
  assert.equal(old.prepare("UPDATE owners SET work='{}' WHERE id='old' AND lease='l1'").run().changes, 1);
  assert.equal(old.prepare("SELECT 1 AS mine FROM owners WHERE id='old' AND lease='l1'").get().mine, 1);
  if (process.platform !== 'win32') for (const suffix of ['', '-wal', '-shm']) {
    assert.equal(statSync(database + suffix).mode & 0o777, 0o600, suffix);
  }
});

test('a refused write keeps the wake back until it is saved, then sends it once', async t => {
  const a = await make();
  closing(t, a);
  await createLoop(a, 'saved first');
  await a.tool('LoopCreate', { trigger: 'again', prompt: 'recurring event', recurring: true });
  await createJob(a, { command: sleeper(200), onDone: 'job end' });
  const release = hold('BEGIN IMMEDIATE');
  a.events.emit('ready'); a.events.emit('again');
  await delay(1000);
  await a.settle();
  assert.equal(a.messages.length, 0, 'an unsaved wake could be sent again after a crash');
  assert.equal(store(a.id).list().length, 3, 'its loop is not used up either');
  release();
  await until(async () => { await a.settle(); return a.messages.length >= 3; });
  await exactly(a, 3);
  const work = saved(a.id);
  assert.deepEqual(work.jobs.map(job => job.handled), [true]);
  // Exactly what a successor of a crashed pi reads: nothing is left to send.
  const b = await make(a.id, { entries: a.messages.map(m => ({ type: 'custom_message', ...m })) });
  closing(t, b);
  await b.settle(); await delay(400); await b.settle();
  assert.equal(b.messages.length, 0);
});

test('a checkpoint refused after a wake was sent is retried, not resent', async t => {
  const a = await make();
  closing(t, a);
  await createLoop(a, 'sent already');
  let release;
  a.events.on('todo-monitor:before-delivery', () => { release ??= hold('BEGIN IMMEDIATE'); });
  a.events.emit('ready');
  await until(() => a.messages.length === 1);
  await delay(300);
  assert.equal(saved(a.id).notifications.pending.length, 1);
  release();
  await until(() => saved(a.id).notifications.pending.length === 0);
  await exactly(a, 1);
});

// The lock begins between the proof that a wake can be saved and its save.
for (const end of ['recovers', 'reloads', 'quits', 'dies']) test(`the lock takes the save of a finished monitor, then pi ${end}: one wake`, { timeout: 60000 }, async t => {
  const a = await make(undefined, { busy: true });
  closing(t, a);
  let release;
  const finished = [];
  a.events.on('monitor:finished', event => { finished.push(event); release ??= hold('BEGIN IMMEDIATE'); });
  await createJob(a, { command: sleeper(200), onDone: 'kept wake' });
  await until(() => release);
  await delay(400);
  assert.equal(store(a.id).list().length, 1, 'the loop outlives a wake that is not saved');
  if (end === 'reloads' || end === 'quits') await a.shutdown({ reason: end === 'quits' ? 'quit' : 'reload' });
  release();
  const p = end === 'recovers' ? a : await make(a.id, { start: { reason: end === 'reloads' ? 'reload' : 'resume' } });
  closing(t, p);
  if (end === 'recovers') { await until(() => !store(a.id).list().length); assert.equal(finished.length, 1); }
  await until(async () => { await p.settle(); return p.messages.length; });
  await exactly(p, 1);
  assert.match(p.messages[0].content, /kept wake/);
  assert.equal(store(a.id).list().length, 0);
  assert.equal(saved(a.id).jobs[0].handled, true);
});

for (const [kind, dies, args] of [['one-shot', false, { recurring: false }], ['one-shot', true, { recurring: false }], ['last fire', true, { maxFires: 1 }]]) test(`the lock takes the save of a due ${kind}${dies ? ', then pi dies' : ''}: one wake`, async t => {
  beats.length = 0;
  const a = await make();
  closing(t, a);
  await a.tool('LoopCreate', { trigger: '5m', prompt: 'one shot', ...args });
  await createLoop(a, 'opener');
  a.events.emit('ready'); // Its save also records the schedule.
  await exactly(a, 1);
  t.mock.timers.enable({ apis: ['Date'], now: Date.now() });
  t.mock.timers.setTime(Date.now() + 11 * 60_000);
  let release;
  afterWrite = () => { release = hold('BEGIN IMMEDIATE'); };
  beats[0]();
  assert.ok(release);
  await delay(300);
  assert.equal(a.messages.length, 1);
  assert.equal(store(a.id).list().length, 1);
  release();
  const p = dies ? await make(a.id) : a, count = dies ? 1 : 2;
  closing(t, p);
  await until(async () => { await p.settle(); return p.messages.length >= count; });
  await exactly(p, count);
  assert.match(p.messages.at(-1).content, /one shot/);
  assert.equal(store(a.id).list().length, 0);
});
