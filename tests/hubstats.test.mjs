import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import express from 'express';
import { once } from 'node:events';
import { pp2Init, pp2Db } from '../pp2.ts';

// hub-v18: MAIN admin overview carries the hub status board (perHub); a hub admin's overview is scoped to
// its own hub (course-wise + recent filtered, no perHub). Plus the userbot session re-pin endpoint.
async function setup(t) {
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'hubstats-'));
  const api = async (token, method) => { if (method === 'getMe') return { id: 404, is_bot: true }; if (method === 'getUpdates') return []; return { message_id: 1 }; };
  const app = express(); app.use(express.json()); const gate = () => true;
  pp2Init({ app, dataPath: (n) => path.join(tmp, n), token: () => 'fixture-main', apiRoot: 'https://invalid.example', storageChat: () => '-100999',
    ownerIds: () => new Set([12345]), requireAdmin: gate, requireOwner: gate, telegramEnabled: true, adminUrl: '', getMtproto: async () => null, sim: () => null,
    autoJobs: false, readerOptions: { now: () => Date.now(), env: { SECRETS_KEY: 'a-long-test-key-123456' }, telegram: api, copySpacingMs: 0 } }, () => true);
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening');
  t.after(() => { sv.close(); rmSync(tmp, { recursive: true, force: true }); });
  return { base: 'http://127.0.0.1:' + sv.address().port };
}

function seed() {
  const db = pp2Db();
  db.prepare("INSERT INTO kv(k,v) VALUES('hubs', ?)").run(JSON.stringify([{ slug: 'maths', title: 'Maths Hub', ord: 1, visible: true }]));
  db.prepare("INSERT INTO nodes(id,kind,parent,name,ord) VALUES('c1','course',NULL,'BWA Course',1)").run();
  db.prepare("INSERT INTO nodes(id,kind,parent,name,ord) VALUES('s1','subject','c1','S1',1)").run();
  db.prepare("INSERT INTO nodes(id,kind,parent,name,ord) VALUES('f1','folder','s1','F1',1)").run();
  db.prepare("INSERT INTO nodes(id,kind,parent,name,ord,hub) VALUES('c2','course',NULL,'Maths Course',2,'maths')").run();
  db.prepare("INSERT INTO nodes(id,kind,parent,name,ord) VALUES('s2','subject','c2','S2',1)").run();
  db.prepare("INSERT INTO nodes(id,kind,parent,name,ord) VALUES('f2','folder','s2','F2',1)").run();
  const it = db.prepare("INSERT INTO items(id,kind,folder,ord,title,fuid,schat,smsg,created) VALUES(?,?,?,?,?,?,?,?,?)");
  it.run('i1', 'v', 'f1', 1, 'BWA Vid 1', 'd1', '-1009', 1, 1000);
  it.run('i2', 'v', 'f1', 2, 'BWA Vid 2', 'd2', '-1009', 2, 2000);
  it.run('i3', 'p', 'f1', 3, 'BWA PDF', 'd3', '-1009', 3, 3000);
  it.run('i4', 'v', 'f2', 1, 'Maths Vid 1', 'd4', '-1009', 4, 4000);
  db.prepare("INSERT INTO sources(chat,title,type,status) VALUES('-100500','Src','channel','on')").run();
}

const getJson = (base, p, headers = {}) => fetch(base + p, { headers }).then((r) => r.json());
const postJson = (base, p, body) => fetch(base + p, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) }).then((r) => r.json());

test('overview hub board + scoped hub overview + userbots/repin (one pp2Init per file)', async (t) => {
  const { base } = await setup(t);
  seed();

  const main = await getJson(base, '/api/admin/v2/overview');
  assert.ok(Array.isArray(main.perHub), 'MAIN overview carries perHub');
  const bwa = main.perHub.find((h) => h.slug === 'bwa');
  const maths = main.perHub.find((h) => h.slug === 'maths');
  assert.ok(bwa && maths, 'both hubs listed');
  assert.equal(bwa.title, 'Berojgar With Aarav', 'bwa default title');
  assert.equal(bwa.courses, 1); assert.equal(bwa.videos, 2); assert.equal(bwa.pdfs, 1);
  assert.equal(bwa.srcOn, 1); assert.equal(bwa.srcTotal, 1, 'plain source counts as bwa');
  assert.equal(bwa.lastAt, 3000, 'last activity tracked');
  assert.equal(bwa.visible, true);
  assert.equal(maths.title, 'Maths Hub');
  assert.equal(maths.courses, 1); assert.equal(maths.videos, 1); assert.equal(maths.pdfs, 0);
  assert.equal(maths.srcOn, 0); assert.equal(maths.srcTotal, 0);
  assert.equal(maths.lastAt, 4000);
  assert.equal(main.perCourse.length, 2, 'MAIN perCourse unchanged (both hubs, SPA hides it)');

  const scoped = await getJson(base, '/api/admin/v2/overview', { 'x-admin-hub': 'maths' });
  assert.equal(scoped.perHub, undefined, 'hub admin gets no hub board');
  assert.deepEqual(scoped.perCourse.map((c) => c.name), ['Maths Course'], 'hub admin sees only its courses');
  assert.deepEqual(scoped.recent.map((r) => r.t), ['Maths Vid 1'], 'hub admin sees only its recent uploads');

  const bwaScoped = await getJson(base, '/api/admin/v2/overview', { 'x-admin-hub': 'bwa' });
  assert.equal(bwaScoped.perHub, undefined);
  assert.deepEqual(bwaScoped.perCourse.map((c) => c.name), ['BWA Course']);
  assert.deepEqual(bwaScoped.recent.map((r) => r.t), ['BWA PDF', 'BWA Vid 2', 'BWA Vid 1'], 'bwa recent, newest first');

  // ---- userbots/repin: move a session pin between nodes and unpin to the leader ----
  const S1 = '1' + 'A'.repeat(300);
  await postJson(base, '/api/admin/v3/userbots', { session: S1, label: 'pin-test' });
  const db = pp2Db();
  const row = db.prepare("SELECT id FROM ss_secrets WHERE kind='userbot_session'").get();
  assert.ok(row, 'session stored');
  db.prepare("DELETE FROM kv WHERE k=?").run('ub_node:' + row.id); // the add route pins to myNodeId(); start clean

  let r = await postJson(base, '/api/admin/v3/userbots/repin', { id: row.id, node: 'node-9' });
  assert.ok(r.userbots, 'repin ok');
  assert.equal(db.prepare("SELECT v FROM kv WHERE k=?").get('ub_node:' + row.id).v, '"node-9"', 'pin moved to node-9');

  r = await postJson(base, '/api/admin/v3/userbots/repin', { id: row.id, node: '' });
  assert.equal(db.prepare("SELECT v FROM kv WHERE k=?").get('ub_node:' + row.id), undefined, 'empty node unpins (leader connects it)');

  r = await postJson(base, '/api/admin/v3/userbots/repin', { id: 'nope', node: 'x' });
  assert.equal(r.ok, false, 'unknown session refused');
});
