import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import http from 'node:http';
import crypto from 'node:crypto';
import express from 'express';
import { once } from 'node:events';
import { DatabaseSync } from 'node:sqlite';
import { ppanInit, ppanVerify, ppanWho } from '../ppan.ts';

// hub-v18.1: login → fresh Bearer call must verify (prod 8:56 report: 401 on the very next call).
// Plus: stale Bearer must not poison a valid SSO cookie (fix A), and a DB-rotated (panel) password
// is never overridden by the env legacy hash (the never-override rule).
const scrypt = (pw, salt) => `scrypt$16384$8$1$${salt.toString('base64')}$${crypto.scryptSync(pw, salt, 32, { N: 16384, r: 8, p: 1, maxmem: 64 * 1024 * 1024 }).toString('base64')}`;

test('login → Bearer, cookie fallback for stale Bearer, env never overrides DB rotation', async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'authbearer-'));
  const app = express(); app.use(express.json());
  const envSalt = crypto.randomBytes(16);
  const envHash = scrypt('old-env-password', envSalt); // stale: DB row was rotated via the panel afterwards
  ppanInit({
    app, dataPath: (n) => path.join(tmp, n),
    setupKeyOk: () => false, clientIp: () => '1.1.1.1',
    legacyHash: () => envHash, sessionSecret: () => 'bearer-test-secret',
    legacyVerify: () => false, originOk: () => true,
    sendTg: async () => false, health: () => ({}), adminUrl: '', liveStreams: () => 0,
    adminSso: () => ({ allow: true, domain: '.example.com', secure: false }),
  }, express, (req, res) => {
    const who = ppanWho(req, true); // same wiring as server.ts ppRequireAdmin
    if (!who) { res.status(401).json({ ok: false, error: 'login required' }); return false; }
    req.ppAdmin = who; return true;
  });
  // first boot seeded row 1 from the env hash; then the panel rotated it (8:28 prod scenario): row 1 = NEW hash, tv bumped
  const db = new DatabaseSync(path.join(tmp, 'ppan.sqlite'));
  db.prepare('UPDATE admins SET hash=?, tv=tv+1 WHERE id=1').run(scrypt('rotated-pw-123', crypto.randomBytes(16)));
  db.close();
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening');
  const port = sv.address().port;
  const req = (method, p, body, headers = {}) => new Promise((resolve, reject) => {
    const rq = http.request({ host: '127.0.0.1', port, path: p, method, headers: { 'content-type': 'application/json', ...headers } }, (res) => {
      let b = ''; res.on('data', (c) => (b += c)); res.on('end', () => { let j = null; try { j = JSON.parse(b); } catch {} resolve({ status: res.statusCode, headers: res.headers, json: j, raw: b }); });
    });
    rq.on('error', reject); rq.end(body ? JSON.stringify(body) : undefined);
  });
  try {
    // never-override rule: the stale env password must NOT log in; the DB-rotated one must
    let r = await req('POST', '/api/admin/login', { password: 'old-env-password' });
    assert.equal(r.status, 401, 'env (stale) password rejected — DB rotation is authoritative');
    r = await req('POST', '/api/admin/login', { password: 'rotated-pw-123' });
    assert.equal(r.status, 200, 'login with the rotated password: ' + r.raw);
    const tok = r.json.token;
    const cookie = String(r.headers['set-cookie'] || '').match(/pp_admin=[^;]+/)[0];

    // the reported symptom: the very next call with the fresh Bearer must verify
    let me = await req('GET', '/api/admin/me', null, { authorization: 'Bearer ' + tok });
    assert.equal(me.status, 200, 'fresh Bearer verifies: ' + me.raw);
    assert.equal(me.json.me.name, 'Owner');

    // fix A: a stale/garbage Bearer must not poison the valid SSO cookie
    me = await req('GET', '/api/admin/me', null, { authorization: 'Bearer v2.1.0.garbage.garbage', cookie });
    assert.equal(me.status, 200, 'valid cookie wins over a stale Bearer: ' + me.raw);
    me = await req('GET', '/api/admin/me', null, { authorization: 'Bearer v2.1.0.garbage.garbage' });
    assert.equal(me.status, 401, 'stale Bearer alone still 401');
    me = await req('GET', '/api/admin/me', null, { cookie });
    assert.equal(me.status, 200, 'cookie alone still works');

    // rotation semantics: panel password change kills the old token (tv bump) and issues a fresh one
    const rot = await req('POST', '/api/admin/me/password', { old: 'rotated-pw-123', new: 'second-pw-456' }, { authorization: 'Bearer ' + tok });
    assert.equal(rot.status, 200, 'panel rotation works: ' + rot.raw);
    me = await req('GET', '/api/admin/me', null, { authorization: 'Bearer ' + tok });
    assert.equal(me.status, 401, 'pre-rotation token dies (tv bump)');
    const tok2 = rot.json.token;
    me = await req('GET', '/api/admin/me', null, { authorization: 'Bearer ' + tok2 });
    assert.equal(me.status, 200, 'post-rotation token verifies');
    r = await req('POST', '/api/admin/login', { password: 'second-pw-456' });
    assert.equal(r.status, 200, 'login with the newest password');
  } finally { sv.close(); rmSync(tmp, { recursive: true, force: true }); }
});
