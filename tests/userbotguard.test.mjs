import test from 'node:test';
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { createConnectGuard, createUserbot, sharedUserbotClient, userbotConnStatus } from '../userbot.ts';

// hub-v17: the MTProto connect guard — lazy start after boot, exponential backoff on failures,
// permanent stop on a dead session, per-node kill switch. Blocked connects are instant throws so
// the few-second loops stay cheap and the HTTP server is never starved on weak front boxes.
test('connect guard: lazy start, backoff progression, dead session, kill switch', () => {
  let t = 1_000_000;
  const now = () => t;
  const env = { PP_USERBOT_WEAK: '0' };
  const g = createConnectGuard({ now, env });

  // lazy start: blocked during the boot warm-up (30 s on a normal box)
  assert.equal(g.check(), 'warming', 'connects held back right after boot');
  assert.ok(g.status().warmingMs > 0);
  t += 31_000;
  assert.equal(g.check(), '', 'allowed after the warm-up');

  // first failure → ~15 s backoff; a blocked attempt is just a string, no work
  g.fail(new Error('connect_timeout'));
  assert.equal(g.check(), 'backoff');
  let blocked = g.status().blockedForMs;
  assert.ok(blocked >= 15_000 && blocked <= 18_000, `first backoff ~15 s (got ${blocked})`);
  assert.equal(g.status().fails, 1);
  t += 20_000;
  assert.equal(g.check(), '', 'first backoff expired');

  // second failure → ~30 s, third ~60 s (doubling)
  g.fail(new Error('timeout'));
  blocked = g.status().blockedForMs;
  assert.ok(blocked >= 30_000 && blocked <= 36_000, `second backoff ~30 s (got ${blocked})`);
  g.fail(new Error('timeout'));
  blocked = g.status().blockedForMs;
  assert.ok(blocked >= 60_000 && blocked <= 72_000, `third backoff ~60 s (got ${blocked})`);

  // success resets the backoff
  g.ok();
  assert.equal(g.check(), '');
  assert.equal(g.status().fails, 0);
  g.fail(new Error('timeout'));
  blocked = g.status().blockedForMs;
  assert.ok(blocked >= 15_000 && blocked <= 18_000, 'backoff restarts small after a success');

  // many failures cap at 15 minutes
  for (let i = 0; i < 12; i++) g.fail(new Error('timeout'));
  blocked = g.status().blockedForMs;
  assert.ok(blocked <= 900_000 * 1.2 + 1, `backoff capped at 15 min (got ${blocked})`);

  // a dead session stops everything until restart (no reconnect storm, ok() does not revive it)
  const g2 = createConnectGuard({ now, env: { PP_USERBOT_WEAK: '0', PP_USERBOT_BOOT_DELAY_S: '0' } });
  assert.equal(g2.check(), '', 'no warm-up when PP_USERBOT_BOOT_DELAY_S=0');
  g2.fail(new Error('AUTH_KEY_UNREGISTERED'));
  assert.match(g2.check(), /^dead_session:/, 'dead session blocks permanently');
  g2.ok();
  assert.match(g2.check(), /^dead_session:/, 'a success does not revive a dead session');
  assert.match(g2.status().deadReason, /AUTH_KEY_UNREGISTERED/);
  const g3 = createConnectGuard({ now, env: { PP_USERBOT_WEAK: '0', PP_USERBOT_BOOT_DELAY_S: '0' } });
  g3.fail(new Error('session_not_logged_in'));
  assert.match(g3.check(), /^dead_session:/, 'session_not_logged_in is dead too');

  // kill switch
  const g4 = createConnectGuard({ now, env: { PP_USERBOT_DISABLE: '1' } });
  assert.equal(g4.check(), 'disabled', 'PP_USERBOT_DISABLE=1 blocks everything');
  assert.equal(g4.status().disabled, true);

  // weak boxes warm up longer by default
  const g5 = createConnectGuard({ now, env: {}, weak: true });
  assert.equal(g5.check(), 'warming');
  t += 31_000;
  assert.equal(g5.check(), 'warming', 'weak box still warming at 31 s (120 s default)');
  t += 91_000;
  assert.equal(g5.check(), '', 'weak box connects after 120 s');
});

test('PP_USERBOT_DISABLE=1: userbot stays configured-off and tick touches no jobs', async () => {
  const db = new DatabaseSync(':memory:');
  const env = { TELEGRAM_API_ID: '1', TELEGRAM_API_HASH: 'h', TELEGRAM_USERBOT_SESSION: 's', PP_USERBOT_DISABLE: '1' };
  let made = 0;
  const ub = createUserbot({ db, env, botUsername: async () => 'mainbot', makeClient: async () => { made++; return { }; } });
  assert.equal(ub.configured(), false, 'disabled node reports not configured');
  const msg = ub.start('-1001234567890', 1); // queues a backfill job
  assert.match(String(msg), /Started/, 'job queued');
  const did = await ub.tick();
  assert.equal(did, false, 'tick does no work while disabled');
  assert.equal(made, 0, 'no client was ever built');
  const st = ub.status('-1001234567890');
  assert.equal(st.state, 'queued', 'job untouched (not failed) — it waits for the node to be re-enabled');
  assert.equal(ub.conn().disabled, true, 'conn status surfaces the kill switch');
  db.close();
});

test('sharedUserbotClient returns null on a disabled node (streams fall back to the bot)', async () => {
  const c = await sharedUserbotClient({ TELEGRAM_API_ID: '1', TELEGRAM_API_HASH: 'h', TELEGRAM_USERBOT_SESSION: 's', PP_USERBOT_DISABLE: '1' });
  assert.equal(c, null);
});

test('userbotConnStatus shape', () => {
  const s = userbotConnStatus();
  for (const k of ['disabled', 'weak', 'warmingMs', 'fails', 'blockedForMs', 'deadReason']) assert.ok(k in s, `status has ${k}`);
});
