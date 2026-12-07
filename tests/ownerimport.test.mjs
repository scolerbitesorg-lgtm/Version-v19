import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import express from 'express';
import { once } from 'node:events';
import { pp2Init } from '../pp2.ts';

async function setup(t) {
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'oi-')); let now = 10_000, seq = 200; const calls = [];
  const api = async (token, method, args) => { calls.push({ token, method, args }); return { message_id: ++seq }; };
  const app = express(); app.use(express.json());
  const gate = () => true;
  const engine = pp2Init({ app, dataPath: (n) => path.join(tmp, n), token: () => 'fixture-main', apiRoot: 'https://invalid.example', storageChat: () => '-100999',
    ownerIds: () => new Set([12345]), requireAdmin: gate, requireOwner: gate, telegramEnabled: true, adminUrl: '', getMtproto: async () => null, sim: () => null,
    autoJobs: false, readerOptions: { now: () => now, env: {}, telegram: api, copySpacingMs: 0 } }, () => true);
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening'); t.after(() => { sv.close(); rmSync(tmp, { recursive: true, force: true }); });
  return { engine, calls, tick: (ms) => { now += ms; }, base: () => 'http://127.0.0.1:' + sv.address().port };
}
const dm = (id, caption) => ({ message_id: id, from: { id: 12345 }, chat: { id: 12345, type: 'private' }, date: 1, caption,
  video: { file_id: `f${id}`, file_unique_id: `u${id}`, duration: 600, file_size: 5_000_000, width: 1280, height: 720 } });

test('owner DM video is not held for review any more (falls through to the instant path)', async (t) => {
  const { engine } = await setup(t);
  assert.equal(await engine.mainUpdate({ message: dm(20, 'Course: SSC\nSubject: Maths\nTopic: Algebra') }), false);
});

test('explicit /stage batch of the owner is auto-published, even when it was announced earlier and stayed staged', async (t) => {
  const { engine, tick, base } = await setup(t);
  const cand = dm(21, 'Course: Railway\nSubject: GK\nTopic: History');
  assert.equal(await engine.mainUpdate({ message: { from: { id: 12345 }, chat: { id: 12345, type: 'private' }, text: '/stage', reply_to_message: cand } }), true);
  const batches = async () => (await (await fetch(base() + '/api/admin/v3/readers')).json()).batches;
  assert.equal((await batches()).length, 1); const bid = (await batches())[0].id;
  // old behaviour: announced, but review mode keeps it staged
  process.env.PP_OWNER_IMPORT_REVIEW = '1';
  tick(6000); await engine.notices();
  assert.equal(engine.list(bid).batch.status, 'staged');
  // default now: the next sweep publishes it, announced or not
  delete process.env.PP_OWNER_IMPORT_REVIEW;
  await engine.notices();
  assert.equal(engine.list(bid).batch.status, 'publishing');
  await engine.publishQueued(bid);
  assert.equal(engine.list(bid).batch.status, 'live');
  const home = await (await fetch(base() + '/api/v2/home')).json();
  assert.equal(home.latest.length, 1);
  assert.ok(home.courses.some((c) => c.name === 'Railway'), 'course from the caption was created');
});
