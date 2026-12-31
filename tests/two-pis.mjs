// Two pi processes with one session open: only one has its monitors and loops, and both know which.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { spawn, spawnSync } from 'node:child_process';
import { existsSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { child, createJob, createLoop, home, jobPath, make, source, store, until, waitToken, watch } from './harness.mjs';

/** Runs until the test lets it end. It gives up by itself, so that nothing is left behind. */
const waitsFor = name => `n=0; while [ ! -e '${home}/${name}' ] && [ $n -lt 900 ]; do sleep 0.05; n=$((n+1)); done; echo over`;
const letEnd = name => writeFileSync(join(home, name), '');
const report = name => JSON.parse(readFileSync(join(home, name)));
const answer = p => p.then(text => text, error => error.message);

if (process.argv[2] === '--opens') {
  // What a person does with a second pi: open the session, look, go on or leave.
  const [id, end] = process.argv.slice(3);
  const p = await make(id, { start: { reason: 'resume' } });
  const list = await answer(p.tool('MonitorList')), create = await answer(createJob(p, { command: 'true' })), loop = await answer(createLoop(p, 'from the second'));
  p.events.emit('ready');
  await p.settle(); await delay(300); await p.settle();
  writeFileSync(join(home, `opened-${id}`), JSON.stringify({ notes: p.notes, messages: p.messages.map(m => m.content), list, create, loop, probe: p.transfer('probe') ?? null }));
  if (end === 'dies') process.kill(process.pid, 'SIGKILL');
  await p.shutdown({ reason: 'quit' });
  process.exit(0);
}
if (process.argv[2] === '--holds') {
  const [id, name] = process.argv.slice(3);
  const p = await make(id, { busy: true });
  const started = await createJob(p, { command: waitsFor(name), onDone: 'finish once' });
  writeFileSync(join(home, `holds-${id}`), JSON.stringify(started));
  setInterval(() => {}, 1000);
  await new Promise(() => {}); // Until it is killed.
}
if (child) process.exit(2);

function start(...args) {
  const run = spawn(process.execPath, [...(source ? ['--experimental-transform-types'] : []), fileURLToPath(import.meta.url), ...args], { env: process.env, stdio: ['ignore', 'ignore', 'inherit'] });
  run.over = new Promise(resolve => run.on('exit', (code, signal) => resolve(signal ?? code)));
  return run;
}
async function opens(id, end = 'quits') {
  const run = start('--opens', id, end);
  assert.equal(await run.over, end === 'dies' ? 'SIGKILL' : 0);
  return { pid: run.pid, ...report(`opened-${id}`) };
}
async function holds(t, id, name) {
  const run = start('--holds', id, name);
  t.after(async () => { run.kill('SIGKILL'); await run.over; letEnd(name); });
  await until(() => existsSync(join(home, `holds-${id}`)), 1000);
  return { run, wait: waitToken(report(`holds-${id}`), 'monitor') };
}
/** No second wake may follow. */
async function exactly(p, count) {
  await until(() => p.messages.length >= count, 1500);
  await p.settle(); await delay(400); await p.settle();
  assert.equal(p.messages.length, count);
}

for (const end of ['quits', 'dies']) test(`a second pi that opens a live session and ${end} takes, fires and stops nothing`, async t => {
  const a = await make(), name = `gate-${end}`;
  t.after(async () => { letEnd(name); await a.shutdown(); });
  const wait = waitToken(await createJob(a, { command: waitsFor(name), onDone: 'finish once' }), 'monitor');
  await createLoop(a, 'loop of the first');
  const second = await opens(a.id, end);
  assert.match(await a.tool('MonitorList'), /\[running\]/);
  assert.equal(existsSync(jobPath(wait)), true);
  assert.deepEqual(second.messages, [], 'it fires no loop of the first');
  assert.equal(second.notes.length, 1, 'said once');
  for (const said of [second.notes[0], second.list, second.create, second.loop, ...(second.probe?.unresolved ?? [''])]) assert.match(said, new RegExp(`process ${process.pid}\\b`));
  assert.equal(second.probe.ok, false);
  a.events.emit('ready');
  await exactly(a, 1);
  assert.match(a.messages[0].content, /loop of the first/);
  letEnd(name);
  await exactly(a, 2);
  assert.match(a.messages[1].content, /finish once[\s\S]*exitCode=0/);
  assert.deepEqual(a.notes, []);
});

test('a refused pi leaves the session alone when it quits, and another takes over by itself once the first is gone', async t => {
  const id = randomUUID(), { run, wait } = await holds(t, id, 'gate-later');
  const names = new RegExp(`process ${run.pid}\\b`);
  const b = await make(id, { start: { reason: 'resume' } });
  assert.match(b.notes.join(), names);
  await b.shutdown();
  assert.equal(existsSync(jobPath(wait)), true);
  const c = await make(id, { start: { reason: 'resume' } });
  t.after(() => c.shutdown());
  await assert.rejects(c.tool('MonitorList'), names);
  await delay(1500); // It asks again meanwhile, and says nothing more.
  run.kill('SIGKILL');
  await run.over;
  letEnd('gate-later');
  await exactly(c, 1);
  assert.match(c.messages[0].content, /finish once[\s\S]*exitCode=0/);
  assert.equal(c.notes.length, 1);
  assert.ok((await c.tool('MonitorList')).includes(wait));
});

test('a reload keeps the session from a pi that waits for it; a switch to another session gives it free', async t => {
  const a = await make();
  const wait = waitToken(await createJob(a, { command: waitsFor('gate-reload'), onDone: 'finish once' }), 'monitor');
  await a.shutdown({ reason: 'reload' });
  assert.match((await opens(a.id)).list, new RegExp(`process ${process.pid}\\b`));
  const b = await make(a.id, { start: { reason: 'reload' } });
  t.after(async () => { letEnd('gate-reload'); await b.shutdown(); });
  assert.ok((await b.tool('MonitorList')).includes(wait));
  letEnd('gate-reload');
  await exactly(b, 1);
  await b.shutdown({ reason: 'resume', targetSessionFile: join(home, 'elsewhere.jsonl') }); // This process lives on.
  const next = await opens(a.id);
  assert.equal(next.list, 'No monitors.');
  assert.deepEqual(next.notes, []);
});

const database = () => new DatabaseSync(join(home, '.pi', 'loops', 'monitor-v1', 'custody.sqlite'), { timeout: 5000 });
const record = id => { const db = database(); try { return { ...db.prepare('SELECT lease, work FROM owners WHERE id=?').get(id) }; } finally { db.close(); } };
const change = (id, column, value) => { const db = database(); try { db.prepare(`UPDATE owners SET ${column}=? WHERE id=?`).run(value, id); } finally { db.close(); } };

test('a pid that another process has now does not hold the session', async t => {
  const id = randomUUID(), { run, wait } = await holds(t, id, 'gate-pid');
  run.kill('SIGKILL');
  await run.over;
  const lease = JSON.parse(record(id).lease);
  assert.equal(lease.pid, run.pid);
  if (process.platform !== 'win32') assert.ok(lease.started);
  // Alive, but it did not start when the holder did.
  const other = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore' });
  t.after(() => other.kill());
  change(id, 'lease', JSON.stringify({ ...lease, pid: other.pid, started: lease.started && `${lease.started} earlier` }));
  const b = await make(id, { start: { reason: 'resume' } });
  t.after(() => b.shutdown());
  assert.deepEqual(b.notes, []);
  assert.ok((await b.tool('MonitorList')).includes(wait));
});

test('two pis that find the holder gone at the same moment do not both take the session', async t => {
  const id = randomUUID(), { run } = await holds(t, id, 'gate-race');
  run.kill('SIGKILL');
  await run.over;
  const other = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore' });
  t.after(() => other.kill());
  const { exec } = DatabaseSync.prototype;
  t.after(() => { DatabaseSync.prototype.exec = exec; });
  DatabaseSync.prototype.exec = function (sql) {
    if (sql === 'BEGIN IMMEDIATE') {
      DatabaseSync.prototype.exec = exec;
      change(id, 'lease', JSON.stringify({ id: randomUUID(), pid: other.pid })); // The faster one.
    }
    return exec.call(this, sql);
  };
  const b = await make(id, { start: { reason: 'resume' } });
  t.after(() => b.shutdown());
  assert.equal(DatabaseSync.prototype.exec, exec);
  assert.match(b.notes.join(), new RegExp(`process ${other.pid}\\b`));
  assert.equal(JSON.parse(record(id).lease).pid, other.pid);
});

/** A live session whose record another pi has written over without asking, as versions up to 0.5.0 do. */
async function overwritten(t, name, lease) {
  const a = await make(), events = [];
  t.after(async () => { letEnd(name); await a.shutdown(); });
  for (const type of ['monitor:started', 'monitor:finished']) a.events.on(type, ({ monitorId, waitId, status, reason }) => events.push([type.slice(8), monitorId, waitId, status, reason]));
  const wait = waitToken(await createJob(a, { command: waitsFor(name), onDone: 'finish once' }), 'monitor');
  await createLoop(a, 'event loop');
  assert.deepEqual(events.splice(0), [['started', '1', wait, undefined, undefined]]);
  change(a.id, 'lease', lease);
  return { a, events, wait };
}
const LET_GO = ['finished', '1', undefined, 'stopped', 'displaced'];
async function lets(a, events, said) {
  await until(() => a.notes.length > 0);
  assert.match(a.notes[0], said);
  assert.deepEqual(events.splice(0), [LET_GO], 'no waitId: the command has not ended');
  await assert.rejects(a.tool('MonitorList'), said);
  a.events.emit('ready');
  await delay(1500);
  assert.equal(a.messages.length, 0);
  assert.equal(a.notes.length, 1, 'said once');
}

test('a session taken by an older version says so, and learns what became of its command when that pi has quit', async t => {
  const { a, events, wait } = await overwritten(t, 'gate-old', randomUUID());
  await lets(a, events, /older/);
  // The quit of 0.5.0: it stops the command, empties the record and removes the files.
  writeFileSync(join(jobPath(wait), 'stop'), 'true');
  await until(() => JSON.parse(readFileSync(join(jobPath(wait), 'state'))).entry.status === 'stopped');
  change(a.id, 'work', null);
  rmSync(jobPath(wait), { recursive: true });
  await exactly(a, 1);
  assert.match(a.messages[0].content, /finish once[\s\S]*not replayed[\s\S]*stopReason=lost/);
  assert.deepEqual(events, [['finished', '1', wait, 'error', 'lost']]);
  a.events.emit('ready');
  await exactly(a, 2);
  assert.match(a.messages[1].content, /event loop/);
  assert.deepEqual(store(a.id).list(), []);
});

test('a session that the other pi handed over stays let go, and says where its work is', async t => {
  const { a, events } = await overwritten(t, 'gate-handed', randomUUID());
  const db = database();
  db.prepare('INSERT INTO offers VALUES (?, ?)').run(a.id, JSON.stringify({ id: randomUUID(), mode: 'handover', to: randomUUID(), phase: 'claimed' }));
  db.close();
  change(a.id, 'work', null);
  await lets(a, events, /handed over/);
});

test('a pi that waited for a session which was handed over says so, and names no process that is gone', async t => {
  const other = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore' }), { a } = await overwritten(t, 'gate-waited', JSON.stringify({ id: randomUUID(), pid: other.pid }));
  t.after(() => other.kill());
  const b = await make(a.id, { start: { reason: 'resume' } });
  t.after(() => b.shutdown());
  await assert.rejects(b.tool('MonitorList'), new RegExp(`process ${other.pid}\\b`));
  const db = database();
  db.prepare('INSERT INTO offers VALUES (?, ?)').run(a.id, JSON.stringify({ id: randomUUID(), mode: 'handover', to: randomUUID(), phase: 'claimed' }));
  db.close();
  change(a.id, 'work', null);
  other.kill();
  await until(async () => /handed over/.test(await answer(b.tool('MonitorList'))), 100);
  assert.match(await answer(b.tool('MonitorList')), /handed over/);
  assert.match(b.notes.at(-1), /handed over/);
});

test('a session taken by a pi that is gone already is taken back without a word', async t => {
  const { a, events, wait } = await overwritten(t, 'gate-back', JSON.stringify({ id: randomUUID(), pid: spawnSync('true').pid }));
  await delay(600);
  assert.match(await a.tool('MonitorList'), /\[running\]/);
  letEnd('gate-back');
  await exactly(a, 1);
  assert.match(a.messages[0].content, /finish once[\s\S]*exitCode=0/);
  assert.deepEqual(events, [['finished', '1', wait, 'completed', undefined]]);
  assert.deepEqual(a.notes, []);
});

for (const told of [false, true]) test(`listeners count a command again when the other pi is gone${told ? ', also one whose end only that pi was told' : ''}`, async t => {
  const name = `gate-again-${told}`, other = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore' });
  t.after(() => other.kill());
  const { a, events, wait } = await overwritten(t, name, JSON.stringify({ id: randomUUID(), pid: other.pid }));
  await lets(a, events, new RegExp(`process ${other.pid}\\b`));
  if (told) {
    letEnd(name);
    await until(() => JSON.parse(readFileSync(join(jobPath(wait), 'state'))).entry.status === 'completed');
    const work = JSON.parse(record(a.id).work);
    work.jobs[0].handled = true;
    change(a.id, 'work', JSON.stringify(work));
    store(a.id).delete('1');
    a.waits.push(watch(4, wait));
  }
  other.kill();
  await until(() => events.length > 0, 600);
  assert.deepEqual(events[0], ['started', '1', wait, undefined, undefined]);
  letEnd(name);
  await exactly(a, 1);
  assert.match(a.messages[0].content, told ? /#4.*t_abcdefghij/ : /finish once[\s\S]*exitCode=0/);
  assert.deepEqual(events.slice(1), [['finished', '1', wait, 'completed', undefined]]);
  assert.match(await a.tool('MonitorList'), /\[completed\]/);
  assert.equal(a.notes.length, 1);
});
