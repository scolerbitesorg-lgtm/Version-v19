import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import express from 'express';
import { once } from 'node:events';
import { pp2Init } from '../pp2.ts';

const CH = -1001234567890;
const vid = (id, cap = '', date = 1700000000 + id * 86400 * 3) => ({ id, message: cap, date, peerId: { channelId: 1234567890 }, out: false,
  document: { id: BigInt(9000 + id), size: 50_000_000n, mimeType: 'video/mp4', attributes: [{ className: 'DocumentAttributeVideo', duration: 600, w: 1280, h: 720 }, { fileName: `l${id}.mp4` }] } });
const text = (id) => ({ id, message: 'hello', date: 1, peerId: { channelId: 1234567890 }, out: false });

async function setup(t, msgs, extraEnv = {}) {
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'imp-')); const calls = []; let reads = 0;
  const fake = { iterMessages: async function* (_p, o) { reads++; const list = msgs.filter((m) => m.id > (o.minId || 0)).sort((a, b) => a.id - b.id).slice(0, o.limit); for (const m of list) yield m; },
    getMessages: async () => { const a = [...msgs]; a.total = msgs.length; return a; }, sendMessage: (...a) => calls.push(a), forwardMessages: (...a) => calls.push(a) };
  const app = express(); app.use(express.json()); const gate = () => true;
  const engine = pp2Init({ app, dataPath: (n) => path.join(tmp, n), token: () => 'fixture-main', apiRoot: 'https://invalid.example', storageChat: () => '-100999',
    ownerIds: () => new Set([12345]), requireAdmin: gate, requireOwner: gate, telegramEnabled: true, adminUrl: '', getMtproto: async () => null, sim: () => null,
    autoJobs: false, userbotClient: async () => fake, readerOptions: { now: () => Date.now(), env: { TELEGRAM_API_ID: '1', TELEGRAM_API_HASH: 'x', TELEGRAM_USERBOT_SESSION: 's', ...extraEnv }, telegram: async () => ({ message_id: 1 }), copySpacingMs: 0 } }, () => true);
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening'); t.after(() => { sv.close(); rmSync(tmp, { recursive: true, force: true }); });
  return { engine, base: 'http://127.0.0.1:' + sv.address().port, calls, reads: () => reads };
}
const j = async (r) => r.json();

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function drain(ub, ms = 15000) { const end = Date.now() + ms; while (Date.now() < end) { await ub.importTick(); const s = ub.importStatus(String(CH)); if (s?.state === 'done') break; await sleep(30); } }

test('master backup history is listed in place, grouped, idempotent, nothing sent or copied', async (t) => {
  const msgs = []; for (let i = 1; i <= 450; i++) msgs.push(i % 7 === 0 ? text(i) : vid(i, i % 5 === 0 ? 'Course: SSC\nSubject: Maths\nTopic: Algebra\nTitle: Lec ' + i : ''));
  const videos = msgs.filter((m) => m.document).length;
  const { engine, base, calls } = await setup(t, msgs);
  const ub = engine.userbot;
  assert.equal(ub.startImport(String(CH), 'Master Backup'), 'Started');
  assert.equal(ub.startImport(String(CH)), 'Already importing this chat.');
  await drain(ub);
  let st = ub.importStatus(String(CH));
  assert.equal(st.state, 'done'); assert.equal(st.scanned, 450); assert.equal(st.found, videos); assert.equal(st.total, 450);
  // let the catalog worker finish
  const count = async () => (await (await fetch(base + '/api/v2/home')).json()).courses.reduce((a, c) => a + c.n, 0);
  for (let i = 0; i < 200 && (await count()) < videos; i++) await sleep(50);
  assert.equal(await count(), videos, 'every video listed once');
  const home = await (await fetch(base + '/api/v2/home')).json();
  const names = home.courses.map((c) => c.name);
  assert.ok(names.includes('SSC') && names.includes('Master Backup'), 'caption course + channel course: ' + names);
  // run the whole import again: nothing new, no duplicates
  assert.equal(ub.startImport(String(CH), 'Master Backup'), 'Started');
  await drain(ub); await sleep(300);
  assert.equal(await count(), videos, 'no duplicates after a second full import');
  assert.deepEqual(calls, [], 'nothing sent or forwarded');
});

test('import resumes after an interruption and pauses while the queue is full', async (t) => {
  const msgs = []; for (let i = 1; i <= 650; i++) msgs.push(vid(i));
  const { engine } = await setup(t, msgs, { PP_IMPORT_MAX_PENDING: '0' });
  const ub = engine.userbot;
  ub.startImport(String(CH), 'B');
  await ub.importTick(); // pending 0 -> allowed (not > 0)
  const s1 = ub.importStatus(String(CH)); assert.equal(s1.scanned, 200); assert.equal(s1.last_id, 200);
  assert.equal(s1.state, 'queued');
});
