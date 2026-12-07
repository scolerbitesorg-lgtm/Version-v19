import test from 'node:test';
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { createDlStore, sqliteConn } from '../ppdl.ts';

const UID = 'a'.repeat(24);
const DAY = 24 * 3600 * 1000;
// 2026-12-06 12:00 IST
let T = Date.UTC(2026, 11, 6, 6, 30);
function mk() {
  const db = new DatabaseSync(':memory:');
  const conn = sqliteConn(db);
  return { db, conn, s: createDlStore(async () => conn, () => T) };
}

test('daily points go first, earned are permanent, daily refresh at IST midnight without accumulating', async () => {
  const { s } = mk();
  await s.register(UID, 'Aarav');
  await s.userAction('aarav', 'bonus', 7);                       // 7 earned
  let me = await s.me(UID); assert.deepEqual([me.earned, me.daily, me.left], [7, 5, 12]);
  const g = await s.grant(UID, 'v1');                           // spends daily first
  assert.deepEqual([g.src, g.earned, g.daily, g.left], ['d', 7, 4, 11]);
  // later same day: 4 more downloads empty the daily pot, then earned is used
  for (let i = 0; i < 4; i++) await s.grant(UID, 'v' + i);
  me = await s.me(UID); assert.deepEqual([me.earned, me.daily, me.left], [7, 0, 7]);
  const e = await s.grant(UID, 'vx'); assert.equal(e.src, 'e'); assert.deepEqual([e.earned, e.daily], [6, 0]);
  // before midnight IST nothing changes
  T = Date.UTC(2026, 11, 6, 18, 20);                           // 23:50 IST
  me = await s.me(UID); assert.deepEqual([me.earned, me.daily], [6, 0]);
  T = Date.UTC(2026, 11, 6, 18, 31);                           // 00:01 IST next day
  me = await s.me(UID); assert.deepEqual([me.earned, me.daily, me.left], [6, 5, 11]); // earned kept, daily back to 5
  // unused daily points do not pile up
  T += 3 * DAY;
  me = await s.me(UID); assert.deepEqual([me.earned, me.daily, me.left], [6, 5, 11]);
});

test('refund goes back to the pot the point came from', async () => {
  const { s } = mk();
  await s.register(UID, 'Aarav'); await s.userAction('aarav', 'bonus', 2);
  for (let i = 0; i < 5; i++) await s.grant(UID, 'd' + i);
  const e = await s.grant(UID, 'ev'); assert.equal(e.src, 'e');
  await s.refund(UID, 'ev', 'e');
  let me = await s.me(UID); assert.deepEqual([me.earned, me.daily], [2, 0]);
  const d = await s.grant(UID, 'ev2'); assert.equal(d.src, 'e'); await s.refund(UID, 'ev2', 'e');
  await s.refund(UID, 'd4', 'd');
  me = await s.me(UID); assert.deepEqual([me.earned, me.daily], [2, 1]);
  // a daily refund after midnight does nothing (the day's pot is already fresh)
  const g = await s.grant(UID, 'z'); assert.equal(g.src, 'd');
  T += DAY;
  await s.refund(UID, 'z', 'd');
  me = await s.me(UID); assert.deepEqual([me.earned, me.daily], [2, 5]);
});

test('each successful grant lowers the total by exactly one (5 -> 4 -> 3)', async () => {
  const { s } = mk();
  await s.register(UID, 'Aarav');
  assert.equal((await s.grant(UID, 'v')).left, 4);
  assert.equal((await s.grant(UID, 'v')).left, 3); // same video again is charged again
  assert.equal((await s.me(UID)).left, 3);
});

test('migration: old users keep earned credits, used one-time quota becomes a fresh daily allowance', async () => {
  const { s, conn } = mk();
  await s.register(UID, 'Old');                               // creates schema
  const U2 = 'c'.repeat(24), U3 = 'd'.repeat(24);
  const ins = (u, n, used, bonus) => conn.query('INSERT INTO cl_users(uid,name,name_lc,created_ms,used,bonus,last_ms) VALUES($1,$2,$3,1,$4,$5,1)', [u, n, n.toLowerCase(), used, bonus]);
  await ins(U2, 'Heavy', 7, 3);   // old: left max(0,5+3-7)=1. quota took 5, bonus spent 2 -> earned 1
  await ins(U3, 'Light', 2, 4);   // old: left 7. quota took 2 -> earned 4 intact
  const h = await s.me(U2); assert.deepEqual([h.earned, h.daily, h.left], [1, 5, 6]);
  const l = await s.me(U3); assert.deepEqual([l.earned, l.daily, l.left], [4, 5, 9]);
  // never loses earned credit: left is never lower than the old left
  assert.ok(h.left >= 1 && l.left >= 7);
  const ov = await s.overview(); const row = ov.users.find((u) => u.name === 'Heavy'); assert.equal(row.earned, 1);
});

test('watch earning: credits are permanent, and today stream time is tracked', async () => {
  const { s } = mk();
  await s.register(UID, 'Aarav');
  await s.earnWatch(UID, 1800); await s.earnWatch(UID, 1800);  // 1 hour total
  const me = await s.me(UID);
  assert.equal(me.earned, 1); assert.equal(me.watchTodayS, 3600); assert.equal(me.watchUnitS, 3600); assert.equal(me.watchPendingS, 0);
  await s.earnWatch(UID, 900);
  assert.equal((await s.me(UID)).watchPendingS, 900);
  T += 2 * DAY;
  const m2 = await s.me(UID); assert.equal(m2.earned, 1); assert.equal(m2.watchTodayS, 0);
});
