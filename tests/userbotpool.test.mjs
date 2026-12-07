import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, readdirSync, readFileSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { DatabaseSync } from 'node:sqlite';
import express from 'express';
import { once } from 'node:events';
import { createUserbot, createUserbotPool } from '../userbot.ts';
import { pp2Init } from '../pp2.ts';

const S1 = '1' + 'AaBbCcDdEe'.repeat(30);
const S2 = '1' + 'FfGgHhIiJj'.repeat(30);
const S3 = '1' + 'KkLlMmNnOo'.repeat(30);
const TOKEN = '7123456789:AAHdemoTOKENdemoTOKENdemoTOKEN_abc12';

const fakeClient = (id) => ({ id, reads: 0, handlers: [],
  iterMessages: async function* (_p, o) { this.reads++; for (const m of (fakeClient.msgs || []).filter((m) => m.id > (o.minId || 0)).sort((a, b) => a.id - b.id).slice(0, o.limit)) yield m; },
  getMessages: async () => { const a = [...(fakeClient.msgs || [])]; a.total = a.length; return a; },
  forwardMessages: async () => ({}),
  addEventHandler(fn) { this.handlers.push(fn); },
  removeEventHandler() {},
  disconnect: async () => {} });
const vid = (id, chatId = 1234567890) => ({ id, message: 'Title: Lec ' + id, date: 1700000000 + id, peerId: { channelId: chatId }, out: false,
  document: { id: BigInt(9000 + id), size: 50_000_000n, mimeType: 'video/mp4', attributes: [{ className: 'DocumentAttributeVideo', duration: 600, w: 1280, h: 720 }, { fileName: `l${id}.mp4` }] } });

test('userbot pool: least-busy reads, floodwait/error backoff, dedupe with env session, reload on add/remove', async () => {
  const sessions = [{ id: 'sa', label: 'userbot 1', hint: '…Ee', value: S1 }, { id: 'sb', label: 'userbot 2', hint: '…Jj', value: S2 }];
  const clients = new Map();
  const pool = createUserbotPool({ env: {}, max: 4, sessions: () => sessions, makeClient: async (s) => { if (!clients.has(s)) clients.set(s, fakeClient(s)); return clients.get(s); } });
  assert.equal(pool.count(), 2);
  const h1 = await pool.acquire(); assert.ok(h1);
  assert.equal(pool.status().find((e) => e.id === 'sa').busy, 1);
  const h2 = await pool.acquire(); assert.ok(h2);
  assert.notEqual(h1.client.id, h2.client.id, 'second read goes to the less busy session');
  h1.release(true); h2.release(false, 60); // sb flooded
  assert.equal(pool.status().find((e) => e.id === 'sb').state, 'floodwait');
  const h3 = await pool.acquire(); assert.ok(h3);
  assert.equal(h3.client.id, S1, 'flooded session is skipped');
  h3.release(true);
  // env session with the same value as a chat session is deduped (one Telegram connection per session)
  const pool2 = createUserbotPool({ env: { TELEGRAM_API_ID: '1', TELEGRAM_API_HASH: 'x', TELEGRAM_USERBOT_SESSION: S1 }, sessions: () => sessions, makeClient: async (s) => fakeClient(s) });
  assert.equal(pool2.count(), 2);
  assert.equal(pool2.status()[0].source, 'env');
  pool2.reload();
  sessions.pop(); // remove sb
  pool2.reload();
  assert.equal(pool2.count(), 1);
});

test('createUserbot spreads reads across the pool and pins the watcher to the primary session', async () => {
  const sessions = [{ id: 'sa', label: 'u1', hint: '', value: S1 }, { id: 'sb', label: 'u2', hint: '', value: S2 }];
  const clients = new Map();
  const mk = async (s) => { if (!clients.has(s)) clients.set(s, fakeClient(s)); return clients.get(s); };
  const pool = createUserbotPool({ env: {}, sessions: () => sessions, makeClient: mk });
  fakeClient.msgs = [vid(1), vid(2), vid(3)];
  const db = new DatabaseSync(':memory:');
  const got = [];
  const ub = createUserbot({ db, env: {}, pool, botUsername: async () => 'main_bot', pageSize: 2, pauseMs: 0,
    watchChats: () => ['-1001234567890'], lastKnown: () => 0, pendingQueue: () => 0, chatTitle: () => 'T',
    onPost: (chat, msg, media) => got.push([chat, msg, media.fuid]) });
  assert.equal(ub.configured(), true, 'pool sessions count as configured');
  assert.equal(ub.startImport('-1001234567890', 'T'), 'Started');
  await ub.importTick(); await ub.importTick(); await ub.importTick();
  assert.equal(ub.importStatus('-1001234567890').state, 'done');
  assert.equal(got.length, 3);
  assert.ok(await ub.ensureWatch(), 'watcher attaches');
  const used = [...clients.values()].filter((c) => c.handlers.length);
  assert.equal(used.length, 1, 'watcher pinned to exactly one client');
  assert.equal(used[0].id, clients.get(S1).id, 'watcher is on the primary (first) session');
  assert.equal(ub.poolStatus().length, 2);
});

async function setup(t, env = {}) {
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'ubp-')); const calls = [];
  const api = async (token, method) => { calls.push({ method, token }); if (method === 'getMe') return { id: 404, is_bot: true, username: 'maths_helper_bot' }; if (method === 'getUpdates') return []; return { message_id: 1 }; };
  const app = express(); app.use(express.json()); const gate = () => true;
  const engine = pp2Init({ app, dataPath: (n) => path.join(tmp, n), token: () => 'fixture-main', apiRoot: 'https://invalid.example', storageChat: () => '-100999',
    ownerIds: () => new Set([12345]), requireAdmin: gate, requireOwner: gate, telegramEnabled: true, adminUrl: '', getMtproto: async () => null, sim: () => null,
    autoJobs: false, readerOptions: { now: () => Date.now(), env: { SECRETS_KEY: 'a-long-test-key-123456', ...env }, telegram: api, copySpacingMs: 0 } }, () => true);
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening'); t.after(() => { sv.close(); rmSync(tmp, { recursive: true, force: true }); });
  return { engine, tmp, base: 'http://127.0.0.1:' + sv.address().port };
}
const msg = (from, text, id = 1) => ({ message: { message_id: id, from: { id: from }, chat: { id: from, type: 'private' }, text, date: 1 } });

test('/setuserbot adds sessions up to the cap, /rmbot userbot:<id> removes one, sessions never in files or admin output', async (t) => {
  const { engine, tmp, base } = await setup(t);
  assert.equal(await engine.mainUpdate(msg(777, '/setuserbot')), false, 'stranger gets nothing');
  await engine.mainUpdate(msg(12345, '/setuserbot pehli'));
  await engine.mainUpdate(msg(12345, S1, 2));
  await engine.mainUpdate(msg(12345, '/setuserbot doosri', 3));
  await engine.mainUpdate(msg(12345, S2, 4));
  const db = new DatabaseSync(path.join(tmp, 'pp2.sqlite'));
  assert.equal(db.prepare("SELECT count(*) c FROM ss_secrets WHERE kind='userbot_session'").get().c, 2, 'adds instead of replacing');
  assert.equal(db.prepare("SELECT count(*) c FROM ss_secrets WHERE kind='userbot_session' AND label='doosri'").get().c, 1, 'label kept');
  // duplicate session refused
  await engine.mainUpdate(msg(12345, '/setuserbot', 5));
  await engine.mainUpdate(msg(12345, S2, 6));
  assert.equal(db.prepare("SELECT count(*) c FROM ss_secrets WHERE kind='userbot_session'").get().c, 2);
  for (const f of readdirSync(tmp)) if (!f.endsWith('.tmp') && /sqlite/.test(f)) assert.ok(!readFileSync(path.join(tmp, f)).includes('AaBbCcDdEe') && !readFileSync(path.join(tmp, f)).includes('FfGgHhIiJj'), 'session not in ' + f);
  const ubList = (await (await fetch(base + '/api/admin/v3/userbots')).json()).userbots;
  assert.equal(ubList.length, 2);
  assert.ok(!JSON.stringify(ubList).includes('AaBbCcDdEe'), 'session value never in the admin view');
  const sid = ubList.find((u) => u.source === 'chat').id;
  await engine.mainUpdate(msg(12345, '/rmbot userbot:' + sid, 7));
  assert.equal(db.prepare("SELECT count(*) c FROM ss_secrets WHERE kind='userbot_session'").get().c, 1);
  db.close();
});

test('admin API: add helper bot by raw token (owner-gated), list unified registry incl. userbots, remove', async (t) => {
  const { engine, tmp, base } = await setup(t);
  const bad = await fetch(base + '/api/admin/v3/readers/dynamic', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ label: 'x', chatIds: ['-100700'], token: 'nope' }) });
  assert.equal(bad.ok, false);
  const r = await (await fetch(base + '/api/admin/v3/readers/dynamic', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ label: 'Maths', chatIds: ['-100700'], token: TOKEN }) })).json();
  assert.ok(r.ok && r.reader.id, JSON.stringify(r));
  const db = new DatabaseSync(path.join(tmp, 'pp2.sqlite'));
  assert.ok(db.prepare("SELECT secret_id FROM reader_bots WHERE id=?").get(r.reader.id).secret_id, 'token stored encrypted');
  const all = await (await fetch(base + '/api/admin/v3/readers')).json();
  assert.ok(!JSON.stringify(all).includes('AAHdemo'), 'token never in the admin view');
  const rm = await (await fetch(base + '/api/admin/v3/readers/' + r.reader.id, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ action: 'remove' }) })).json();
  assert.ok(rm.ok && rm.removed);
  assert.equal(db.prepare('SELECT count(*) c FROM ss_secrets').get().c, 0, 'token deleted from the store');
  db.close();
});

test('admin API: add/remove userbot sessions over HTTP', async (t) => {
  const { base } = await setup(t);
  const bad = await fetch(base + '/api/admin/v3/userbots', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ label: 'x', session: 'short' }) });
  assert.equal(bad.ok, false);
  const r = await (await fetch(base + '/api/admin/v3/userbots', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ label: 'u1', session: S3 }) })).json();
  assert.ok(r.ok && r.userbots.length === 1, JSON.stringify(r));
  const rm = await (await fetch(base + '/api/admin/v3/userbots/remove', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ id: 'all' }) })).json();
  assert.ok(rm.ok && rm.userbots.length === 0);
});
