import test from 'node:test';
import assert from 'node:assert/strict';
import { createLive } from '../live.ts';

const U = 'u'.repeat(24);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function fakeRes() {
  const chunks = [];
  const listeners = {};
  return {
    chunks,
    writeHead() {},
    write(s) { chunks.push(String(s)); return true; },
    flush() {},
    end() { listeners.close?.(); },
    on(ev, f) { listeners[ev] = f; },
    text: () => chunks.join(''),
  };
}
const fakeReq = () => ({ on() {} });
const mkLive = (over = {}) => createLive({ pollMs: 30, max: 2, meBatch: async (uids) => Object.fromEntries(uids.map((u) => [u, { name: 'Test', left: 7, earned: 3, daily: 5, dailyMax: 5, watchTodayS: 0, watchPendingS: 0, watchUnitS: 3600 }])), ...over });

test('hello on connect, me push on poke, cat nudge on notify, state for polling, cap refuses', async () => {
  const live = mkLive();
  const res = fakeRes();
  assert.equal(live.sse(fakeReq(), res, U), true);
  assert.match(res.text(), /event: hello\ndata: \{"v":1\}/, 'hello right after connect');

  // local write pokes the user's points at once (debounced ~120ms)
  live.pokeUser(U);
  await sleep(300);
  assert.match(res.text(), /event: me\ndata: \{[^}]*"left":7/, 'me after poke');

  // catalog change nudges every client (debounced ~250ms)
  live.notifyCat();
  await sleep(400);
  assert.match(res.text(), /event: cat\ndata: \{"v":2\}/, 'cat after notifyCat');

  // polling fallback returns the same shape
  const st = await live.state(U);
  assert.equal(st.v, 2);
  assert.equal(st.me.left, 7);

  // a change with no clients still bumps the version so pollers see it
  live.stop();
  live.notifyCat();
  assert.equal((await live.state('')).v, 3);

  // cap: second stream on a max:1 node is refused so the caller can answer 503
  const tight = mkLive({ max: 1 });
  assert.equal(tight.sse(fakeReq(), fakeRes(), U), true);
  assert.equal(tight.sse(fakeReq(), fakeRes(), U), false);
  tight.stop();
});

test('me event fires again only when the view changes', async () => {
  let left = 7;
  const live = mkLive({ meBatch: async (uids) => Object.fromEntries(uids.map((u) => [u, { left }])) });
  const res = fakeRes();
  live.sse(fakeReq(), res, U);
  await sleep(120); // a few ticks: initial push only, no repeats while unchanged
  const n1 = (res.text().match(/event: me/g) || []).length;
  assert.equal(n1, 1);
  left = 6; // a download on another node (or the bot service) spends one point
  await sleep(120);
  const n2 = (res.text().match(/event: me/g) || []).length;
  assert.equal(n2, 2);
  assert.match(res.text(), /"left":6/);
  live.stop();
});
