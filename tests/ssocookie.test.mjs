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
import { ppanInit, ppanVerify, ppanTokenFrom } from '../ppan.ts';

// hub-v16 SSO: password login सिर्फ़ MAIN admin host पर; success पर pp_admin cookie (Domain = वही main host)
// जो उसके subdomain hub admins को खोलती है; logout cookie साफ़ करता है।
test('admin SSO: main-host login sets a family cookie, hub host rejects password login', async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'ssocookie-test-'));
  const app = express(); app.use(express.json());
  const sso = (req) => {
    const host = String(req.headers.host || '').split(':')[0];
    if (host === 'main.example.com') return { allow: true, domain: '.example.com', secure: true };
    return { allow: false };
  };
  ppanInit({
    app, dataPath: (n) => path.join(tmp, n),
    setupKeyOk: () => false, clientIp: () => '1.1.1.1',
    legacyHash: () => '', sessionSecret: () => 'sso-test-secret',
    legacyVerify: () => false, originOk: () => true,
    sendTg: async () => false, health: () => ({}), adminUrl: '', liveStreams: () => 0,
    adminSso: sso,
  }, express, (req, res) => {
    const tok = ppanTokenFrom(req, true);
    const who = tok && ppanVerify(tok);
    if (!who) { res.status(401).json({ ok: false, error: 'login required' }); return false; }
    req.ppAdmin = who;
    return true;
  });
  // seed an Owner admin directly (same scrypt format as ppan's scryptHashAsync)
  const salt = crypto.randomBytes(16);
  const hash = `scrypt$16384$8$1$${salt.toString('base64')}$${crypto.scryptSync('test-password-1', salt, 32, { N: 16384, r: 8, p: 1, maxmem: 64 * 1024 * 1024 }).toString('base64')}`;
  const db = new DatabaseSync(path.join(tmp, 'ppan.sqlite'));
  db.prepare('INSERT INTO admins(name, email, role, hash, created, disabled, tv) VALUES(?,?,?,?,?,0,1)').run('Owner', 'owner@example.com', 'owner', hash, Date.now());
  db.close();
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening');
  const port = sv.address().port;
  const post = (hostHeader, p, body, extraHeaders = {}) => new Promise((resolve, reject) => {
    const rq = http.request({ host: '127.0.0.1', port, path: p, method: 'POST', headers: { 'content-type': 'application/json', host: hostHeader, ...extraHeaders } }, (res) => {
      let b = ''; res.on('data', (c) => (b += c)); res.on('end', () => { let j = null; try { j = JSON.parse(b); } catch {} resolve({ status: res.statusCode, headers: res.headers, json: j }); });
    });
    rq.on('error', reject); rq.end(JSON.stringify(body));
  });
  const get = (hostHeader, p, extraHeaders = {}) => new Promise((resolve, reject) => {
    http.get({ host: '127.0.0.1', port, path: p, headers: { host: hostHeader, ...extraHeaders } }, (res) => {
      let b = ''; res.on('data', (c) => (b += c)); res.on('end', () => { let j = null; try { j = JSON.parse(b); } catch {} resolve({ status: res.statusCode, headers: res.headers, json: j }); });
    }).on('error', reject);
  });
  try {
    // ppanTokenFrom: bearer precedence + cookie gating
    assert.equal(ppanTokenFrom({ headers: { authorization: 'Bearer abc', cookie: 'pp_admin=zzz' } }, true), 'abc', 'bearer wins over cookie');
    assert.equal(ppanTokenFrom({ headers: { cookie: 'a=1; pp_admin=tok123; b=2' } }, true), 'tok123', 'cookie read on an admin host');
    assert.equal(ppanTokenFrom({ headers: { cookie: 'pp_admin=tok123' } }, false), '', 'cookie ignored off admin hosts');
    assert.equal(ppanTokenFrom({ headers: {} }, true), '', 'no credentials');

    // hub admin host: password login refused
    let r = await post('bwa.main.example.com', '/api/admin/login', { password: 'test-password-1' });
    assert.equal(r.status, 403, 'hub admin host: password login rejected');
    assert.match(String(r.json.error || ''), /MAIN admin/i);

    // unrelated host: also refused
    r = await post('evil.example.org', '/api/admin/login', { password: 'test-password-1' });
    assert.equal(r.status, 403, 'non-admin host: password login rejected');

    // MAIN host: login works and sets the family SSO cookie
    r = await post('main.example.com', '/api/admin/login', { password: 'test-password-1' });
    assert.equal(r.status, 200, 'main admin login ok');
    assert.equal(r.json.ok, true);
    const sc = String(r.headers['set-cookie'] || '');
    assert.match(sc, /pp_admin=/, 'SSO cookie set');
    assert.match(sc, /Domain=\.example\.com/, 'cookie scoped to the main host family');
    assert.match(sc, /HttpOnly/, 'cookie HttpOnly');
    assert.match(sc, /Secure/, 'cookie Secure on https');
    assert.match(sc, /Path=\/api\/admin/, 'cookie limited to the admin API');
    const cookieTok = decodeURIComponent((sc.match(/pp_admin=([^;]+)/) || [])[1] || '');
    assert.ok(ppanVerify(cookieTok), 'cookie carries a valid admin token');

    // the cookie alone opens the admin API (hub admin rides the main session)
    r = await get('bwa.main.example.com', '/api/admin/me', { cookie: 'pp_admin=' + encodeURIComponent(cookieTok) });
    assert.equal(r.status, 200, 'cookie session works on the hub admin host');
    assert.equal(r.json.me.name, 'Owner');

    // logout clears the cookie
    r = await post('main.example.com', '/api/admin/logout', {});
    assert.equal(r.status, 200);
    assert.match(String(r.headers['set-cookie'] || ''), /pp_admin=;/, 'logout clears the cookie');
    assert.match(String(r.headers['set-cookie'] || ''), /Max-Age=0/, 'cleared cookie expires immediately');
  } finally {
    sv.close(); rmSync(tmp, { recursive: true, force: true });
  }
});
