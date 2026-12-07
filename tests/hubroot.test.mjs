import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import http from 'node:http';
import express from 'express';
import { once } from 'node:events';
import { pp2Init, pp2RootRedirect } from '../pp2.ts';

// hub-v15: hub content lives only on its own host. The root host (hub grid) serves no catalog:
// /home 404s, search is empty, nodes/folders/items 404, hub cards carry no content counts,
// and /h/<slug> redirects to the hub's own subdomain.
test('hub-v15: root host serves no hub content; hubs answer only on their own host', async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'hubroot-test-'));
  const api = async (t, method) => { if (method === 'getMe') return { id: 404, is_bot: true }; if (method === 'getUpdates') return []; return { message_id: 1 }; };
  const app = express(); app.use(express.json()); const allow = () => true;
  pp2Init({ app, dataPath: (n) => path.join(tmp, n), token: () => 'fixture-main', apiRoot: 'https://invalid.example', storageChat: () => '-100999',
    ownerIds: () => new Set([1]), requireAdmin: allow, requireOwner: allow, telegramEnabled: true, adminUrl: '', getMtproto: async () => null, sim: () => null,
    autoJobs: false, readerOptions: { now: () => 10_000, env: {}, telegram: api, copySpacingMs: 0 } }, () => false);
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening');
  const port = sv.address().port;
  const get = (p, host) => new Promise((resolve, reject) => {
    http.get({ host: '127.0.0.1', port, path: p, headers: host ? { host } : {} }, (res) => {
      let b = ''; res.on('data', (c) => (b += c)); res.on('end', () => { try { resolve({ status: res.statusCode, body: JSON.parse(b) }); } catch (e) { reject(e); } });
    }).on('error', reject);
  });
  const post = (b) => new Promise((resolve, reject) => {
    const data = JSON.stringify(b);
    const rq = http.request({ host: '127.0.0.1', port, path: '/api/admin/v2/op', method: 'POST', headers: { 'content-type': 'application/json', 'content-length': Buffer.byteLength(data) } }, (res) => {
      let x = ''; res.on('data', (c) => (x += c)); res.on('end', () => { try { resolve({ status: res.statusCode, body: JSON.parse(x) }); } catch (e) { reject(e); } });
    });
    rq.on('error', reject); rq.end(data);
  });
  const ROOT = 'rojgarpro.cc.cd', BWA = 'bwa.rojgarpro.cc.cd', MATHS = 'maths.rojgarpro.cc.cd';
  const OLD = { root: process.env.PP_HUB_ROOT, base: process.env.PP_HUB_BASE };
  process.env.PP_HUB_ROOT = '1'; process.env.PP_HUB_BASE = ROOT;
  try {
    // content: a bwa course with a video, and a maths course with a video
    const cBwa = (await post({ op: 'node.create', name: 'BWA course' })).body.id;
    await post({ op: 'hub.save', slug: 'maths', title: 'Maths' });
    const cMaths = (await post({ op: 'node.create', name: 'Maths course', hub: 'maths' })).body.id;
    assert.ok(cBwa && cMaths);
    const { DatabaseSync } = await import('node:sqlite');
    const db = new DatabaseSync(path.join(tmp, 'pp2.sqlite'));
    db.prepare("INSERT INTO nodes(id,kind,parent,name,ord,hidden,created) VALUES('fb1','folder',?,'BWA folder',1,0,1000)").run(cBwa);
    db.prepare("INSERT INTO nodes(id,kind,parent,name,ord,hidden,created) VALUES('fm1','folder',?,'Maths folder',1,0,1000)").run(cMaths);
    db.prepare("INSERT INTO items(id,kind,folder,ord,title,fuid,schat,smsg,created) VALUES('vb1','v','fb1',1,'BWA video','fu_b1','c',1,1000)").run();
    db.prepare("INSERT INTO items(id,kind,folder,ord,title,fuid,schat,smsg,created) VALUES('vm1','v','fm1',1,'Maths video','fu_m1','c',2,1000)").run();
    db.close();

    // root host: no hub content at all
    let r = await get('/api/v2/home', ROOT);
    assert.equal(r.status, 404, 'root: /home has no hub home');
    r = await get('/api/v2/home', 'www.' + ROOT);
    assert.equal(r.status, 404, 'www root: /home has no hub home');
    r = await get('/api/v2/q?s=bwa', ROOT);
    assert.equal(r.status, 200); assert.deepEqual(r.body.items, [], 'root: search returns nothing');
    r = await get('/api/v2/i/vb1', ROOT);
    assert.equal(r.status, 404, 'root: bwa item not served');
    r = await get('/api/v2/n/' + cBwa, ROOT);
    assert.equal(r.status, 404, 'root: bwa course not served');
    r = await get('/api/v2/f/fb1', ROOT);
    assert.equal(r.status, 404, 'root: bwa folder listing not served');

    // root host: hub cards exist but carry no content counts
    r = await get('/api/v2/hubs', ROOT);
    assert.equal(r.status, 200); assert.equal(r.body.at, 'root');
    assert.equal(r.body.hubs.length, 2);
    for (const h of r.body.hubs) { assert.equal(h.n, undefined, 'no video count on a public hub card'); assert.equal(h.courses, undefined, 'no course count on a public hub card'); }

    // hub hosts: own content only
    r = await get('/api/v2/home', BWA);
    assert.equal(r.status, 200); assert.equal(r.body.hub, 'bwa');
    assert.ok(r.body.courses.some((c) => c.id === cBwa), 'bwa host serves bwa courses');
    assert.ok(!r.body.courses.some((c) => c.id === cMaths), 'bwa host does not serve maths courses');
    r = await get('/api/v2/i/vb1', BWA);
    assert.equal(r.status, 200, 'bwa item on the bwa host');
    r = await get('/api/v2/i/vm1', BWA);
    assert.equal(r.status, 404, 'maths item is not served on the bwa host');
    r = await get('/api/v2/i/vm1', MATHS);
    assert.equal(r.status, 200, 'maths item on the maths host');
    r = await get('/api/v2/i/vb1', MATHS);
    assert.equal(r.status, 404, 'bwa item is not served on the maths host');
    r = await get('/api/v2/n/' + cMaths, MATHS);
    assert.equal(r.status, 200, 'maths course on the maths host');
    r = await get('/api/v2/n/' + cBwa, MATHS);
    assert.equal(r.status, 404, 'bwa course is not served on the maths host');
    r = await get('/api/v2/q?s=video', MATHS);
    assert.equal(r.status, 200);
    assert.deepEqual(r.body.items.map((i) => i.id), ['vm1'], 'maths search returns only maths videos');

    // redirects: /h/<slug> on the root host moves to the hub's own host; /h collapses to the grid
    const rq = (p) => ({ method: 'GET', originalUrl: p, headers: { host: ROOT, 'x-forwarded-proto': 'https' }, query: {} });
    assert.equal(pp2RootRedirect(rq('/h/bwa')), 'https://bwa.rojgarpro.cc.cd/');
    assert.equal(pp2RootRedirect(rq('/h/maths')), 'https://maths.rojgarpro.cc.cd/');
    assert.equal(pp2RootRedirect(rq('/h')), 'https://rojgarpro.cc.cd/');
    assert.equal(pp2RootRedirect(rq('/')), null, 'the grid itself stays');
    assert.equal(pp2RootRedirect(rq('/watch/abc')), 'https://bwa.rojgarpro.cc.cd/watch/abc', 'old site paths still go to bwa');
  } finally {
    if (OLD.root === undefined) delete process.env.PP_HUB_ROOT; else process.env.PP_HUB_ROOT = OLD.root;
    if (OLD.base === undefined) delete process.env.PP_HUB_BASE; else process.env.PP_HUB_BASE = OLD.base;
    sv.close(); rmSync(tmp, { recursive: true, force: true });
  }
});
