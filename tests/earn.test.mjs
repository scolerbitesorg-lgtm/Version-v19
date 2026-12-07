import test from 'node:test';
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { createDlStore, sqliteConn } from '../ppdl.ts';

const A = 'a'.repeat(24), B = 'b'.repeat(24), C = 'c'.repeat(24), D = 'd'.repeat(24);
async function stores() {
  const out = [];
  let t = Date.UTC(2026, 11, 6, 6, 0, 0);
  const clock = { now: () => t, adv: (ms) => { t += ms; } };
  const db = new DatabaseSync(':memory:'); const conn = sqliteConn(db);
  out.push(['sqlite', createDlStore(async () => conn, clock.now), clock]);
  const { newDb } = await import('pg-mem'); const pg = newDb();
  let t2 = t; const clock2 = { now: () => t2, adv: (ms) => { t2 += ms; } };
  out.push(['pg', createDlStore(async () => { const { Client } = pg.adapters.createPg(); const cl = new Client(); await cl.connect(); return cl; }, clock2.now), clock2]);
  return out;
}

test('watch time: 1 credit per hour, max 5 per day, resets next day, unregistered earns nothing', async () => {
  for (const [kind, s, clock] of await stores()) {
    assert.equal((await s.earnWatch(A, 3600)).credited, 0, kind + ' unregistered');
    await s.register(A, 'Watcher');
    assert.equal((await s.earnWatch(A, 1800)).credited, 0);
    assert.equal((await s.earnWatch(A, 1800)).credited, 1, kind);
    assert.equal((await s.me(A)).left, 6);
    for (let i = 0; i < 6; i++) await s.earnWatch(A, 3600);
    const me = await s.me(A);
    assert.equal(me.earnedToday, 5, kind + ' capped at 5/day'); assert.equal(me.left, 10);
    clock.adv(24 * 3600 * 1000);
    assert.equal((await s.earnWatch(A, 3600)).credited, 1, kind + ' next day earns again');
    await s.setEarn({ earn_watch_per_hr: 2, earn_watch_max_day: 1 });
    clock.adv(24 * 3600 * 1000);
    assert.equal((await s.earnWatch(A, 1800)).credited, 1, kind + ' admin rate 2/hr');
    assert.equal((await s.earnWatch(A, 3600)).credited, 0, kind + ' admin cap 1/day');
  }
});

test('referral: +5 once per new account, not self, not existing users, capped, admin configurable', async () => {
  for (const [kind, s] of await stores()) {
    await s.register(A, 'Referrer');
    const code = (await s.me(A)).refCode; assert.match(code, /^[A-Za-z0-9]{10}$/);
    await s.register(B, 'Friend', code);
    assert.equal((await s.me(A)).left, 10, kind); assert.equal((await s.me(A)).refs, 1);
    await s.register(B, 'Friend', code); assert.equal((await s.me(A)).left, 10, kind + ' re-register pays nothing');
    await s.register(A, 'Referrer', code); assert.equal((await s.me(A)).left, 10, kind + ' self ref pays nothing');
    await s.register(C, 'Third', 'nosuchcode1'); assert.equal((await s.me(C)).left, 5);
    await s.setEarn({ earn_ref: 2, earn_ref_max: 2 });
    await s.register(D, 'Fourth', code); assert.equal((await s.me(A)).left, 12, kind + ' admin amount');
    const E = 'e'.repeat(24); await s.register(E, 'Fifth', code); assert.equal((await s.me(A)).left, 12, kind + ' per-referrer cap');
    assert.equal((await s.overview()).earn.earn_ref, 2);
  }
});
