import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { DatabaseSync } from 'node:sqlite';
import http from 'node:http';
import express from 'express';
import { once } from 'node:events';
import { pp2Init, pp2RootRedirect } from '../pp2.ts';

test('owner telegram commands: /hubadd /slot /hubs, strangers ignored, nothing visible until hub is made visible', async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'hub2-test-')); const sent = [];
  const api = async (token, method, args) => { if (method === 'sendMessage') sent.push(String(args.text)); if (method === 'getMe') return { id: 4, is_bot: true }; if (method === 'getUpdates') return []; return { message_id: 1 }; };
  const app = express(); app.use(express.json()); const allow = () => true;
  const engine = pp2Init({ app, dataPath: (n) => path.join(tmp, n), token: () => 'fixture-main', apiRoot: 'https://invalid.example', storageChat: () => '-100999',
    ownerIds: () => new Set([1]), requireAdmin: allow, requireOwner: allow, telegramEnabled: true, adminUrl: '', getMtproto: async () => null, sim: () => null,
    autoJobs: false, readerOptions: { now: () => 1, env: {}, telegram: api, copySpacingMs: 0 } }, () => false);
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening'); const base = 'http://127.0.0.1:' + sv.address().port;
  const db = new DatabaseSync(path.join(tmp, 'pp2.sqlite'));
  const m = (from, text) => ({ message: { message_id: 1, from: { id: from }, chat: { id: from, type: 'private' }, text, date: 1 } });
  try {
    db.prepare("INSERT INTO sources(chat,title,type,status,added) VALUES('-100800','Bio slot','channel','off',1)").run();
    assert.equal(await engine.mainUpdate(m(9, '/hubadd bio Biology')), false);
    assert.equal(await engine.mainUpdate(m(1, '/hubadd bio Biology')), true);
    assert.deepEqual((await (await fetch(base + '/api/v2/hubs')).json()).hubs.map((h) => h.slug), ['bwa'], 'new hub hidden');
    assert.equal(await engine.mainUpdate(m(1, '/slot -100800 bio Rakesh sir')), true);
    const r = db.prepare("SELECT status,teacher,map FROM sources WHERE chat='-100800'").get();
    assert.equal(r.status, 'on'); assert.equal(r.teacher, 'Rakesh sir');
    assert.equal(db.prepare('SELECT hub FROM nodes WHERE id=?').get(r.map).hub, 'bio');
    // hub hosting: root host = hub grid, subdomain = hub, off by default
    const hget = (path, host) => new Promise((res, rej) => { http.get({ host: '127.0.0.1', port: sv.address().port, path, headers: { host } }, (r) => { let b = ''; r.on('data', (c) => (b += c)); r.on('end', () => res(JSON.parse(b))); }).on('error', rej); });
    const hubsAt = (host) => hget('/api/v2/hubs', host);
    let d = await hubsAt('rojgarpro.cc.cd'); assert.equal(d.at, undefined); assert.equal(d.sub, undefined);
    process.env.PP_HUB_BASE = 'rojgarpro.cc.cd'; process.env.PP_HUB_ROOT = '1';
    try {
      d = await hubsAt('rojgarpro.cc.cd'); assert.equal(d.at, 'root'); assert.equal(d.base, 'rojgarpro.cc.cd');
      d = await hubsAt('bwa.rojgarpro.cc.cd'); assert.equal(d.at, undefined); assert.equal(d.sub, 'bwa');
      assert.equal(d.hubs[0].slug, 'bwa'); assert.equal(d.hubs[0].title, 'Berojgar With Aarav');
      d = await hubsAt('nope.rojgarpro.cc.cd'); assert.equal(d.sub, undefined);
      const hm = await hget('/api/v2/home', 'bio.rojgarpro.cc.cd'); assert.equal(hm.ok, true);
    } finally { delete process.env.PP_HUB_BASE; delete process.env.PP_HUB_ROOT; }
    assert.equal(await engine.mainUpdate(m(1, '/hubs')), true);
    assert.equal((await (await fetch(base + '/api/v2/home?hub=bio')).json()).flat, undefined);
    await fetch(base + '/api/admin/v2/op', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ op: 'hub.save', slug: 'bio', title: 'Biology', layout: 'flat-list', visible: true }) });
    const fl = await (await fetch(base + '/api/v2/home?hub=bio')).json(); assert.equal(fl.flat, true); assert.deepEqual(fl.courses, []);
    assert.equal((await (await fetch(base + '/api/v2/home')).json()).flat, undefined, 'bwa never flat');
  } finally { db.close(); sv.close(); rmSync(tmp, { recursive: true, force: true }); }
});

test('root redirect: only with PP_HUB_ROOT, old site links go to bwa, /h paths move to hub hosts (hub-v15)', () => {
  const rq = (url, host = 'rojgarpro.cc.cd', method = 'GET') => ({ method, originalUrl: url, url, query: {}, headers: { host } });
  assert.equal(pp2RootRedirect(rq('/watch/abc')), null, 'off by default');
  process.env.PP_HUB_BASE = 'rojgarpro.cc.cd'; process.env.PP_HUB_ROOT = '1';
  try {
    assert.equal(pp2RootRedirect(rq('/')), null, 'bare root = grid');
    assert.equal(pp2RootRedirect(rq('/watch/abc?x=1')), 'https://bwa.rojgarpro.cc.cd/watch/abc?x=1');
    assert.equal(pp2RootRedirect(rq('/?course=c1')), 'https://bwa.rojgarpro.cc.cd/?course=c1');
    assert.equal(pp2RootRedirect(rq('/h/bio')), 'https://bio.rojgarpro.cc.cd/', 'hub-v15: /h/<slug> moves to the hub host');
    assert.equal(pp2RootRedirect(rq('/h')), 'https://rojgarpro.cc.cd/', 'hub-v15: /h collapses to the grid');
    assert.equal(pp2RootRedirect(rq('/watch/abc', 'bwa.rojgarpro.cc.cd')), null, 'subdomain never redirects');
    assert.equal(pp2RootRedirect(rq('/watch/abc', 'rojgarpro.cc.cd', 'POST')), null);
    assert.equal(pp2RootRedirect(rq('/x', 'www.rojgarpro.cc.cd')), 'https://bwa.rojgarpro.cc.cd/x');
  } finally { delete process.env.PP_HUB_BASE; delete process.env.PP_HUB_ROOT; }
});
