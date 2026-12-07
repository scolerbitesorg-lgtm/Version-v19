import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import http from 'node:http';
import express from 'express';
import { once } from 'node:events';
import { pp2Init, pp2AdminHostScope, pp2AdminConfigured } from '../pp2.ts';

// hub-v14: /api/v2/hubs exposes the admin domain (ADMIN_BASE_DOMAIN) and the scope
// of the requesting admin host: '' = MAIN admin, '<slug>' = a hub's own admin, absent = not an admin host.
test('admin domain: /api/v2/hubs reports adminBase and the scope from the admin host', async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'admindomain-test-'));
  const api = async (t, method) => { if (method === 'getMe') return { id: 404, is_bot: true }; if (method === 'getUpdates') return []; return { message_id: 1 }; };
  const app = express(); app.use(express.json()); const allow = () => true;
  pp2Init({ app, dataPath: (n) => path.join(tmp, n), token: () => 'fixture-main', apiRoot: 'https://invalid.example', storageChat: () => '-100999',
    ownerIds: () => new Set([1]), requireAdmin: allow, requireOwner: allow, telegramEnabled: true, adminUrl: '', getMtproto: async () => null, sim: () => null,
    autoJobs: false, readerOptions: { now: () => 10_000, env: {}, telegram: api, copySpacingMs: 0 } }, () => false);
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening');
  const port = sv.address().port;
  const get = (host) => new Promise((resolve, reject) => {
    http.get({ host: '127.0.0.1', port, path: '/api/v2/hubs', headers: host ? { host } : {} }, (res) => {
      let b = ''; res.on('data', (c) => (b += c)); res.on('end', () => { try { resolve(JSON.parse(b)); } catch (e) { reject(e); } });
    }).on('error', reject);
  });
  const OLD = process.env.ADMIN_BASE_DOMAIN;
  const OLDH = process.env.ADMIN_HOSTS;
  try {
    // unset: no admin domain configured, fields stay absent (old behavior)
    delete process.env.ADMIN_BASE_DOMAIN;
    delete process.env.ADMIN_HOSTS;
    let r = await get('rojgarproadmin.cc.cd');
    assert.equal(r.ok, true);
    assert.equal(r.adminBase, undefined, 'no ADMIN_BASE_DOMAIN: adminBase absent');
    assert.equal(r.adminSub, undefined, 'no ADMIN_BASE_DOMAIN: adminSub absent');
    assert.equal(r.adminMain, undefined, 'nothing configured: adminMain absent');
    assert.equal(pp2AdminConfigured(), false, 'nothing configured');
    assert.equal(pp2AdminHostScope('anything.example.com'), '', 'no config: exported scope permissive (old any-host behavior)');

    process.env.ADMIN_BASE_DOMAIN = 'rojgarproadmin.cc.cd';
    r = await get('rojgarproadmin.cc.cd');
    assert.equal(r.adminBase, 'rojgarproadmin.cc.cd');
    assert.equal(r.adminSub, '', 'bare admin base = MAIN admin scope');

    r = await get('bwa.rojgarproadmin.cc.cd');
    assert.equal(r.adminSub, 'bwa', 'bwa.<admin base> = bwa hub scope');

    r = await get('bwa.rojgarproadmin.cc.cd:443');
    assert.equal(r.adminSub, 'bwa', 'a port on the host is ignored');

    r = await get('rojgarpro.cc.cd');
    assert.equal(r.adminBase, 'rojgarproadmin.cc.cd', 'user host still learns the admin base');
    assert.equal(r.adminSub, undefined, 'user host is not an admin scope');

    r = await get('not-bwa.rojgarproadmin.cc.cd.evil.example');
    assert.equal(r.adminSub, undefined, 'look-alike suffix does not match');

    // hub-v16: ADMIN_HOSTS list — extra MAIN hosts (bare) and explicit host=slug hub admins
    process.env.ADMIN_HOSTS = 'admin.rojgarpro.cc.cd, maths-plus.example.com=maths';
    r = await get('admin.rojgarpro.cc.cd');
    assert.equal(r.adminSub, '', 'bare ADMIN_HOSTS entry = MAIN admin scope');
    r = await get('bwa.admin.rojgarpro.cc.cd');
    assert.equal(r.adminSub, 'bwa', '<slug>.<any MAIN host> = that hub admin');
    r = await get('maths-plus.example.com');
    assert.equal(r.adminSub, 'maths', 'explicit host=slug entry');
    r = await get('deep.sub.admin.rojgarpro.cc.cd');
    assert.equal(r.adminSub, undefined, 'multi-label subdomain is not an admin host');
    r = await get('rojgarpro.cc.cd');
    assert.equal(r.adminSub, undefined, 'user-facing host is not an admin host');
    assert.equal(r.adminMain, 'rojgarproadmin.cc.cd', 'adminMain = bare ADMIN_BASE_DOMAIN first');
    assert.equal(pp2AdminHostScope('bwa.rojgarproadmin.cc.cd'), 'bwa', 'exported scope: hub admin under the base domain');
    assert.equal(pp2AdminHostScope('www.example.org'), null, 'exported scope: unrelated host is not an admin host');
    assert.equal(pp2AdminConfigured(), true, 'configured');
  } finally {
    if (OLD === undefined) delete process.env.ADMIN_BASE_DOMAIN; else process.env.ADMIN_BASE_DOMAIN = OLD;
    if (OLDH === undefined) delete process.env.ADMIN_HOSTS; else process.env.ADMIN_HOSTS = OLDH;
    sv.close(); rmSync(tmp, { recursive: true, force: true });
  }
});
