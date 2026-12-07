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


test('hub-v15: messages posted by the userbot itself (out) are imported, not skipped', async (t) => {
  const msgs = []; for (let i = 1; i <= 120; i++) msgs.push({ ...vid(i, i % 3 === 0 ? 'Course: COBRA\nTitle: Lec ' + i : ''), out: i % 2 === 0 });
  const videos = msgs.filter((m) => m.document).length;
  const { engine, base } = await setup(t, msgs);
  const ub = engine.userbot;
  assert.equal(ub.startImport(String(CH), 'Master Backup'), 'Started');
  await drain(ub);
  const st = ub.importStatus(String(CH));
  assert.equal(st.state, 'done'); assert.equal(st.found, videos, 'out and in videos alike are found');
  const count = async () => (await (await fetch(base + '/api/v2/home')).json()).courses.reduce((a, c) => a + c.n, 0);
  for (let i = 0; i < 200 && (await count()) < videos; i++) await sleep(50);
  assert.equal(await count(), videos, 'userbot-posted videos land in the catalog');
  const home = await (await fetch(base + '/api/v2/home')).json();
  assert.ok(home.courses.some((c) => c.name === 'COBRA'), 'caption course from out messages is created');
});
