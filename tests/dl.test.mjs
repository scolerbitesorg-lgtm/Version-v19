import test from 'node:test';
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { createDlStore, sqliteConn } from '../ppdl.ts';

function mkStore() {
  const db = new DatabaseSync(':memory:');
  db.exec('PRAGMA journal_mode=WAL');
  const conn = sqliteConn(db);
  const store = createDlStore(async () => conn);
  return store;
}
const UID = 'a'.repeat(24), UID2 = 'b'.repeat(24);

test('register, quota accounting, unique names', async () => {
  const s = mkStore();
  assert.deepEqual(await s.register(UID, 'Aarav'), { ok: true, name: 'Aarav', granted: 5, used: 0, bonus: 0, blocked: false, left: 5, earned: 0, daily: 5, dailyMax: 5, created_ms: (await s.me(UID)).created_ms, last_ms: (await s.me(UID)).last_ms });
  const dupe = await s.register(UID2, 'aarav'); // same name, different case, different device
  assert.equal(dupe.ok, false);
  assert.equal(dupe.error, 'name_taken');
  const again = await s.register(UID, 'aarav'); // same device re-registering is idempotent
  assert.equal(again.ok, true);
  await s.setQuota(2);
  const me = await s.me(UID);
  assert.equal(me.granted, 2);
  assert.equal(me.left, 2);
});

test('grant decrements atomically and stops at zero', async () => {
  const s = mkStore();
  await s.setQuota(2);
  await s.register(UID, 'Test User');
  const g1 = await s.grant(UID, 'v_x');
  assert.equal(g1.ok, true);
  assert.equal(g1.left, 1);
  const g2 = await s.grant(UID, 'v_y');
  assert.equal(g2.left, 0);
  const g3 = await s.grant(UID, 'v_z');
  assert.equal(g3.ok, false);
  assert.equal(g3.error, 'no_credits');
  // bonus adds room; reset restores
  await s.userAction('test user', 'bonus', 3);
  assert.equal((await s.grant(UID, 'v_w')).left, 2);
  await s.userAction('test user', 'block', 0);
  assert.equal((await s.grant(UID, 'v_q')).error, 'blocked');
  await s.userAction('test user', 'unblock', 0);
  await s.userAction('test user', 'reset', 0);
  assert.equal((await s.me(UID)).left, 5); // quota 2 + bonus 3 after reset
  const unreg = await s.grant('c'.repeat(24), 'v_x');
  assert.equal(unreg.error, 'need_register');
});

test('overview lists users with quota state', async () => {
  const s = mkStore();
  await s.register(UID, 'One User');
  await s.grant(UID, 'v_1');
  const ov = await s.overview();
  assert.equal(ov.defaultQuota, 5);
  assert.equal(ov.totalDownloads, 1);
  assert.equal(ov.users[0].used, 1);
  assert.equal(ov.users[0].left, 4);
});

test('store works against real Postgres SQL (pg-mem)', async () => {
  const { newDb } = await import('pg-mem');
  const pg = newDb();
  const store = createDlStore(async () => { const { Client } = pg.adapters.createPg(); const cl = new Client(); await cl.connect(); return cl; });
  await store.register(UID, 'Pg User');
  await store.setQuota(1);
  assert.equal((await store.grant(UID, 'v_1')).left, 0);
  assert.equal((await store.grant(UID, 'v_2')).error, 'no_credits');
});

test('refund gives a credit back and never goes below zero', async () => {
  const s = mkStore();
  await s.register(UID, 'Refunder');
  await s.grant(UID, 'v_r');
  assert.equal((await s.me(UID)).left, 4);
  await s.refund(UID, 'v_r');
  assert.equal((await s.me(UID)).left, 5);
  await s.refund(UID, 'v_r');
  assert.equal((await s.me(UID)).left, 5);
  assert.equal((await s.overview()).totalDownloads, 0);
});
