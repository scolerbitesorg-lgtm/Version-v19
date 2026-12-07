import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import express from 'express';
import { once } from 'node:events';
import { pp2Init, pp2Db } from '../pp2.ts';

// hub-v19: /api/admin/v2/queue/reimport — dup-review requeue with noDup. The heuristic skip is bypassed,
// but an identical FILE (same fuid) is still blocked, so re-import can never create a real duplicate.
const CAP = 'course: C1\nsubject: S1\ntopic: T1\ntitle: Lecture One';
async function setup(t) {
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'queueforce-'));
  const realFetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    if (String(url).startsWith('https://tg.invalid')) return new Response(JSON.stringify({ ok: true, result: { message_id: 777, id: 404, is_bot: true } }));
    return realFetch(url, init);
  };
  const app = express(); app.use(express.json()); const gate = () => true;
  pp2Init({ app, dataPath: (n) => path.join(tmp, n), token: () => 'fixture-main', apiRoot: 'https://tg.invalid', storageChat: () => '-100999',
    ownerIds: () => new Set([12345]), requireAdmin: gate, requireOwner: gate, telegramEnabled: true, adminUrl: '', getMtproto: async () => null, sim: () => null,
    autoJobs: false, readerOptions: { now: () => Date.now(), env: { SECRETS_KEY: 'a-long-test-key-123456' }, telegram: async () => ({ message_id: 1 }), copySpacingMs: 0 } }, () => true);
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening');
  t.after(() => { sv.close(); globalThis.fetch = realFetch; rmSync(tmp, { recursive: true, force: true }); });
  return { base: 'http://127.0.0.1:' + sv.address().port };
}
const post = (base, p, body) => fetch(base + p, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) }).then((r) => r.json());
const payload = (fuid) => JSON.stringify({ kind: 'v', fuid, fid: '', size: 100000, mime: 'video/mp4', dur: 3000, w: 854, h: 480, caption: CAP, fname: '' });
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

test('reimport requeues dup rows with noDup; identical fuid still blocked at process time', async (t) => {
  const { base } = await setup(t);
  const db = pp2Db();
  const ins = db.prepare("INSERT INTO queue(chat,msg,payload,state,created,err) VALUES('-100MB',?,?,'dup',1000,'same as vX (length+size)')");
  ins.run(100, payload('fuid-OLD')); // the original, processed first: creates the C1/S1/T1 path and lands
  ins.run(101, payload('fuid-A'));   // heuristic duplicate of the original (same title+dur+size, same folder)
  ins.run(102, payload('fuid-B'));

  let r = await post(base, '/api/admin/v2/queue/reimport', { chat: '-100MB', msgs: [100] });
  assert.equal(r.requeued, 1);
  await sleep(2200);
  assert.equal(db.prepare("SELECT state FROM queue WHERE msg=100").get().state, 'done', 'original landed: ' + JSON.stringify(db.prepare('SELECT err FROM queue WHERE msg=100').get()));
  const orig = db.prepare("SELECT id, folder FROM items WHERE fuid='fuid-OLD'").get();
  assert.ok(orig, 'original item exists');

  r = await post(base, '/api/admin/v2/queue/reimport', { chat: '-100MB', msgs: [101, 102] });
  assert.equal(r.requeued, 2);
  let row = db.prepare("SELECT * FROM queue WHERE msg=101").get();
  assert.equal(row.state, 'q', 'dup row requeued');
  assert.equal(JSON.parse(row.payload).noDup, 1, 'noDup flag set');
  assert.equal(row.err, null, 'old dup note cleared');
  await sleep(2200);
  const landed = db.prepare("SELECT id, folder FROM items WHERE fuid='fuid-A'").get();
  assert.ok(landed, 'noDup row landed despite the heuristic dup target (same course folder, same title/dur/size)');
  assert.equal(landed.folder, orig.folder, 'landed next to the original');
  assert.equal(db.prepare("SELECT state FROM queue WHERE msg=101").get().state, 'done');

  // same fuid posted again WITHOUT noDup: unconditional fuid check still marks it a dup — no real duplicate
  ins.run(103, payload('fuid-A'));
  db.prepare("UPDATE queue SET state='q', err=NULL WHERE msg=103").run();
  await post(base, '/api/admin/v2/queue/reimport', { chat: '-100MB', msgs: [102] }); // no-op requeue, just kicks the worker
  await sleep(2200);
  assert.equal(db.prepare("SELECT state FROM queue WHERE msg=103").get().state, 'dup', 'same fuid re-post is still a dup');
  assert.equal(db.prepare("SELECT count(*) c FROM items WHERE fuid='fuid-A'").get().c, 1, 'no duplicate item created');

  // done rows are untouched by reimport
  r = await post(base, '/api/admin/v2/queue/reimport', { chat: '-100MB', msgs: [100] });
  assert.equal(r.requeued, 0, 'done row untouched');
});
