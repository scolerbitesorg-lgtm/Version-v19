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
import { ppanInit, ppanVerify, ppanWho, ppanAdmKeysSync } from '../ppan.ts';
import { dumpDb, applyDb } from '../cluster.ts';

// hub-v19: admin auth material (hash/tv/disabled/role) replicated via pp2 kv 'admKeys' (cluster snapshot).
// Any node must verify the same tokens — even a replica whose LOCAL admins table is stale.
const scrypt = (pw) => { const s = crypto.randomBytes(16); return `scrypt$16384$8$1$${s.toString('base64')}$${crypto.scryptSync(pw, s, 32, { N: 16384, r: 8, p: 1, maxmem: 64 * 1024 * 1024 }).toString('base64')}`; };

test('replicated admKeys win over a stale local admins table', async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'admkeys-'));
  const MAP = {}; // stands in for pp2 kv 'admKeys' (the replicated state)
  let leader = true; // v19.1 test flips this: boot backfill on a non-leader must be dropped
  const app = express(); app.use(express.json());
  ppanInit({
    app, dataPath: (n) => path.join(tmp, n),
    setupKeyOk: () => false, clientIp: () => '1.1.1.1',
    legacyHash: () => scrypt('pw-one-123'), sessionSecret: () => 'admkeys-secret',
    legacyVerify: () => false, originOk: () => true,
    sendTg: async () => false, health: () => ({}), adminUrl: '', liveStreams: () => 0,
    adminSso: () => ({ allow: true }),
    admKeys: () => MAP,
    admKeyPush: (id, rec) => { if (!leader) return; if (rec) MAP[String(id)] = rec; else delete MAP[String(id)]; },
  }, express, (req, res) => {
    const who = ppanWho(req, true);
    if (!who) { res.status(401).json({ ok: false, error: 'login required' }); return false; }
    req.ppAdmin = who; return true;
  });
  const db = new DatabaseSync(path.join(tmp, 'ppan.sqlite'));
  db.close();
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening');
  const port = sv.address().port;
  const req = (method, p, body, headers = {}) => new Promise((resolve, reject) => {
    const rq = http.request({ host: '127.0.0.1', port, path: p, method, headers: { 'content-type': 'application/json', ...headers } }, (res) => {
      let b = ''; res.on('data', (c) => (b += c)); res.on('end', () => { let j = null; try { j = JSON.parse(b); } catch {} resolve({ status: res.statusCode, json: j, raw: b }); });
    });
    rq.on('error', reject); rq.end(body ? JSON.stringify(body) : undefined);
  });
  try {
    // init push: empty map gets published from local rows
    assert.ok(MAP['1'] && MAP['1'].h, 'init publishes local admins into the map');
    let r = await req('POST', '/api/admin/login', { password: 'pw-one-123' });
    assert.equal(r.status, 200, 'login via map: ' + r.raw);
    const t1 = r.json.token;

    // leader-side rotation: local row + map both go to pw2/tv2
    const rot = await req('POST', '/api/admin/me/password', { old: 'pw-one-123', new: 'pw-two-456' }, { authorization: 'Bearer ' + t1 });
    assert.equal(rot.status, 200, 'rotation: ' + rot.raw);
    assert.equal(MAP['1'].tv, 2, 'map got the tv bump');
    assert.equal(ppanVerify(t1), null, 'old token dies');
    const t2 = rot.json.token;
    assert.ok(ppanVerify(t2), 'new token verifies');

    // STALE REPLICA: regress the LOCAL table to pw1/tv1 (snapshot not applied yet); map stays pw2/tv2
    const db2 = new DatabaseSync(path.join(tmp, 'ppan.sqlite'));
    db2.prepare('UPDATE admins SET hash=?, tv=1 WHERE id=1').run(scrypt('pw-one-123'));
    db2.close();
    assert.ok(ppanVerify(t2), 'replicated map wins: new token still verifies on the stale replica');
    r = await req('POST', '/api/admin/login', { password: 'pw-two-456' });
    assert.equal(r.status, 200, 'login with the CURRENT password works on the stale replica');
    r = await req('POST', '/api/admin/login', { password: 'pw-one-123' });
    assert.equal(r.status, 401, 'old password rejected on the stale replica');

    // disable replicates: entry d=1 kills the token even while the local row is enabled
    MAP['1'].d = 1;
    assert.equal(ppanVerify(t2), null, 'replicated disable kills the token');
  } finally { sv.close(); rmSync(tmp, { recursive: true, force: true }); }
});

test('v19.1: boot backfill dropped pre-lease heals via ppanAdmKeysSync on leader win', async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'admkeys-sync-'));
  const MAP = {};
  let leader = false; // node boots as a replica: every push is dropped by the leader-only wiring
  const app = express(); app.use(express.json());
  ppanInit({
    app, dataPath: (n) => path.join(tmp, n),
    setupKeyOk: () => false, clientIp: () => '1.1.1.1',
    legacyHash: () => scrypt('pw-boot-123'), sessionSecret: () => 'sync-secret',
    legacyVerify: () => false, originOk: () => true,
    sendTg: async () => false, health: () => ({}), adminUrl: '', liveStreams: () => 0,
    adminSso: () => ({ allow: true }),
    admKeys: () => MAP,
    admKeyPush: (id, rec) => { if (!leader) return; if (rec) MAP[String(id)] = rec; else delete MAP[String(id)]; },
  }, express, (req, res) => {
    const who = ppanWho(req, true);
    if (!who) { res.status(401).json({ ok: false, error: 'login required' }); return false; }
    req.ppAdmin = who; return true;
  });
  assert.deepEqual(MAP, {}, 'boot backfill was dropped while not leader (the v19 production bug)');
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening');
  const port = sv.address().port;
  try {
    // node wins the lease -> onLeader calls ppanAdmKeysSync
    leader = true;
    ppanAdmKeysSync();
    assert.ok(MAP['1'] && MAP['1'].h, 'leader win publishes the admin');
    // partial/stale map heals: corrupt an entry and drop another, sync restores both
    MAP['1'].tv = 99;
    MAP['77'] = { h: 'scrypt$x', tv: 1, d: 0 };
    ppanAdmKeysSync();
    assert.equal(MAP['1'].tv, 1, 'stale tv corrected from the local row');
    assert.equal(MAP['77'], undefined, 'map entry for a deleted admin is removed');
  } finally { sv.close(); rmSync(tmp, { recursive: true, force: true }); }
});

test('admKeys survive a cluster snapshot dump/apply (kv rides along)', () => {
  const a = new DatabaseSync(':memory:');
  a.exec('CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT); CREATE TABLE items(id TEXT PRIMARY KEY, v TEXT)');
  a.prepare('INSERT INTO kv(k,v) VALUES(?,?)').run('admKeys', JSON.stringify({ 1: { h: 'scrypt$x', tv: 3, d: 0, n: 'Owner', e: '', r: 'owner', u: 1 } }));
  a.prepare('INSERT INTO kv(k,v) VALUES(?,?)').run('hubs', '[]');
  const blob = dumpDb(a);
  const b = new DatabaseSync(':memory:');
  b.exec('CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT); CREATE TABLE items(id TEXT PRIMARY KEY, v TEXT)');
  applyDb(b, blob);
  const got = JSON.parse(b.prepare("SELECT v FROM kv WHERE k='admKeys'").get().v);
  assert.equal(got['1'].h, 'scrypt$x', 'admKeys replicated through the snapshot');
  assert.equal(got['1'].tv, 3);
  a.close(); b.close();
});
