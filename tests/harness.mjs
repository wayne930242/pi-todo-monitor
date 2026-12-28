import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { EventEmitter } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as delay } from 'node:timers/promises';
import { after } from 'node:test';

// A child process started by a test shares its parent's temporary home.
export const child = process.argv[2]?.startsWith('--');
export const home = child ? process.env.HOME : mkdtempSync(join(tmpdir(), 'monitor-handoff-'));
process.env.HOME = process.env.USERPROFILE = home;
if (!child) after(() => rmSync(home, { recursive: true, force: true }));
export const source = process.execArgv.includes('--experimental-transform-types');
const { default: extension } = await import(source ? '../src/index.ts' : 'pi-todo-monitor');
export const { LoopStore, pendingMonitorWakes, resolveLoopStorePath } = await import(source ? '../src/api.ts' : 'pi-todo-monitor/api');
export const uuid = '[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}';
export const waitToken = (text, kind) => {
  const match = text.match(new RegExp(`${kind}:${uuid}`));
  assert.ok(match, `missing ${kind} wait id in ${text}`);
  return match[0];
};
export const file = (id) => join(home, `session_${id}.jsonl`);
export const store = (id) => new LoopStore(resolveLoopStorePath(id));
export const tick = () => new Promise(resolve => setImmediate(resolve));
export async function until(predicate, attempts = 200) {
  for (let i = 0; i < attempts; i++) {
    if (await predicate()) return;
    await delay(30);
  }
  assert.fail('timed out waiting for monitor');
}
export async function make(id = randomUUID(), options = {}) {
  const hooks = new Map(), tools = new Map(), bus = new EventEmitter();
  const entries = options.entries ?? [], messages = [], notes = [], waits = options.waits ?? [];
  const events = {
    on(name, fn) { bus.on(name, fn); return () => bus.off(name, fn); },
    emit(name, data) { bus.emit(name, data); },
  };
  const ctx = {
    ui: { setStatus() {}, notify(message) { notes.push(message); } }, cwd: home,
    sessionManager: { getSessionId: () => id, getSessionFile: () => file(id), getEntries: () => entries, getBranch: () => entries },
    isIdle: () => !options.busy, hasPendingMessages: () => false,
  };
  let active = [];
  extension({
    events, registerCommand() {}, registerTool(tool) { tools.set(tool.name, tool); if (!tool.exposure) active.push(tool.name); },
    getAllTools() { return [...tools.values(), ...(options.search ? [{ name: 'tool_search', reachesTools: () => 'all' }] : [])]; },
    getActiveTools: () => active, setActiveTools(names) { options.onSelect?.(names); active = names; },
    on(name, fn) { hooks.set(name, [...(hooks.get(name) ?? []), fn]); },
    sendMessage(message) {
      if (options.failSend) throw new Error('delivery refused');
      options.onSend?.(message, active);
      messages.push(message);
      if (!options.uncommitted) entries.push({ type: 'custom_message', ...message });
    },
  });
  events.on('todo:waits', req => { req.out = { sessionId: id, waits }; });
  if (options.guard) {
    events.on('pi-ask:guard:probe', req => Object.assign(req, { available: true, protocolVersion: 1 }));
    events.on('pi-ask:guard:acquire', req => {
      options.guard.push(req);
      req.response = { status: 'active', acquisitionToken: randomUUID(), ownerId: req.ownerId };
    });
  }
  const hook = async (type, data = {}) => {
    for (const fn of hooks.get(type) ?? []) await fn({ type, ...data }, ctx);
  };
  await hook('session_start', options.start ?? { reason: 'startup' });
  if (options.busy) await hook('agent_start');
  return {
    id, waits, messages, notes, events, hook, tools, active: () => active,
    async tool(name, args = {}) { return (await tools.get(name).execute('test', args, undefined, undefined, ctx)).content[0].text; },
    changed(tasks) { events.emit('todo:changed', { v: 1, sessionId: id, tasks }); },
    async settle() { options.busy = false; await hook('agent_settled'); await tick(); },
    transfer(op, data = {}) {
      const q = { v: 1, mode: 'handover', from: id, op, ...data };
      events.emit('todo-monitor:transfer', q);
      return q.out;
    },
    shutdown(data = { reason: 'quit' }) { return hook('session_shutdown', data); },
  };
}
export const claim = (b, a, transferId) => b.transfer('claim', { from: a.id, to: b.id, transferId });
export function savedOffer(source) {
  const db = new DatabaseSync(join(home, '.pi', 'loops', 'monitor-v1', 'custody.sqlite'), { readOnly: true });
  try { return db.prepare('SELECT offer FROM offers WHERE source=?').get(source).offer; }
  finally { db.close(); }
}
export const watch = (id, waitsOn, uid = 't_abcdefghij') => ({ uid, id, waitsOn });
export const jobPath = wait => join(home, '.pi', 'loops', 'monitor-v1', wait.slice(8));
export const createLoop = (p, prompt = 'inspect') => p.tool('LoopCreate', { trigger: 'ready', prompt });
export const createJob = (p, options = {}) => p.tool('MonitorCreate', { command: 'printf ready', timeout: 0, ...options });
