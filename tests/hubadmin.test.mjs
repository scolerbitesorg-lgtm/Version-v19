import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { DatabaseSync } from 'node:sqlite';
import express from 'express';
import { once } from 'node:events';
import { pp2Init } from '../pp2.ts';
import { createDlStore, sqliteConn } from '../ppdl.ts';

test('hub-scoped admin: lists filtered, writes guarded, courses tagged with the scope hub', async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'hubadmin-test-'));
  const api = async (t, method) => { if (method === 'getMe') return { id: 404, is_bot: true }; if (method === 'getUpdates') return []; return { message_id: 1 }; };
  const app = express(); app.use(express.json()); const allow = () => true;
  pp2Init({ app, dataPath: (n) => path.join(tmp, n), token: () => 'fixture-main', apiRoot: 'https://invalid.example', storageChat: () => '-100999',
    ownerIds: () => new Set([1]), requireAdmin: allow, requireOwner: allow, telegramEnabled: true, adminUrl: '', getMtproto: async () => null, sim: () => null,
    autoJobs: false, readerOptions: { now: () => 10_000, env: {}, telegram: api, copySpacingMs: 0 } }, () => false);
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening');
  const base = 'http://127.0.0.1:' + sv.address().port;
  const j = (p, hub) => fetch(base + p, { headers: hub ? { 'x-admin-hub': hub } : {} }).then((r) => r.json());
  const op = (b, hub) => fetch(base + '/api/admin/v2/op', { method: 'POST', headers: { 'content-type': 'application/json', ...(hub ? { 'x-admin-hub': hub } : {}) }, body: JSON.stringify(b) }).then(async (r) => ({ status: r.status, ...(await r.json()) }));
  const db = new DatabaseSync(path.join(tmp, 'pp2.sqlite'));
  try {
    // two hubs' content: a bwa course (global op, no hub) and an sw course
    const cBwa = (await op({ op: 'node.create', name: 'BWA course' })).id;
    await op({ op: 'hub.save', slug: 'sw', title: 'SW Hub' });
    const cSw = (await op({ op: 'node.create', name: 'SW course', hub: 'sw' })).id;
    const addItem = (id, folder) => db.prepare("INSERT INTO items(id,kind,folder,ord,title,fuid,schat,smsg,created) VALUES(?,'v',?,1,?,?,'c',1,1000)").run(id, folder, 'Video ' + id, 'fu_' + id);
    // root listing: global sees both, scoped sees only its own
    const all = await j('/api/admin/v2/node');
    assert.deepEqual(all.children.map((c) => c.id).sort(), [cBwa, cSw].sort(), 'MAIN admin sees every course');
    const swRoot = await j('/api/admin/v2/node', 'sw');
    assert.deepEqual(swRoot.children.map((c) => c.id), [cSw], 'sw admin sees only sw courses');
    const bwaRoot = await j('/api/admin/v2/node', 'bwa');
    assert.deepEqual(bwaRoot.children.map((c) => c.id), [cBwa], 'bwa admin sees only bwa courses');
    // a scoped admin cannot open the other hub's node
    const cross = await j('/api/admin/v2/node?id=' + cBwa, 'sw');
    assert.equal(cross.ok, false, 'sw admin cannot open a bwa node');
    // items: visible only inside the scope
    addItem('i_bwa', cBwa); addItem('i_sw', cSw);
    const itemsSw = await j('/api/admin/v2/items?p=0', 'sw');
    assert.deepEqual(itemsSw.items.map((i) => i.id), ['i_sw'], 'scoped item list');
    assert.equal(itemsSw.total, 1, 'scoped total');
    const itemsAll = await j('/api/admin/v2/items?p=0');
    assert.equal(itemsAll.items.length, 2, 'MAIN item list');
    // writes: scoped admin cannot touch the other hub, cannot run global-only ops
    assert.equal((await op({ op: 'node.rename', id: cBwa, name: 'hack' }, 'sw')).status, 403, 'cross-hub rename blocked');
    assert.equal((await op({ op: 'hub.save', slug: 'sw', title: 'Hacked' }, 'sw')).status, 403, 'hub.save is MAIN-only');
    assert.equal((await op({ op: 'conn.set', chat: '-1001', hub: 'bwa' }, 'sw')).status, 403, 'conn.set for another hub blocked');
    assert.equal((await op({ op: 'node.rename', id: cSw, name: 'SW renamed' }, 'sw')).status, 200, 'own-hub rename works');
    // a course created inside a hub admin is tagged with that hub automatically
    const cSw2 = (await op({ op: 'node.create', name: 'SW second' }, 'sw')).id;
    assert.equal(db.prepare('SELECT hub FROM nodes WHERE id=?').get(cSw2).hub, 'sw', 'scope tags the new course');
    const cBwa2 = (await op({ op: 'node.create', name: 'BWA second' }, 'bwa')).id;
    assert.equal(db.prepare('SELECT hub FROM nodes WHERE id=?').get(cBwa2).hub, null, 'bwa courses stay NULL (legacy)');
  } finally { db.close(); sv.close(); rmSync(tmp, { recursive: true, force: true }); }
});

test('bonusAll: adds permanent earned points to every non-blocked user', async () => {
  const db = new DatabaseSync(':memory:'); const conn = sqliteConn(db);
  const s = createDlStore(async () => conn);
  const A = 'a'.repeat(24), B = 'b'.repeat(24);
  await s.register(A, 'One'); await s.register(B, 'Two');
  await s.userAction('Two', 'block', 0);
  const r = await s.bonusAll(5);
  assert.equal(r.users, 1, 'only the non-blocked user counted');
  assert.equal(r.points, 5);
  assert.equal((await s.me(A)).earned, 5, 'earned pot grew by 5');
  assert.equal((await s.me(B)).left, 5, 'blocked user untouched (daily only)');
  const r2 = await s.bonusAll(3);
  assert.equal((await s.me(A)).earned, 8, 'stacks');
  assert.equal(r2.users, 1);
});
