import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import express from 'express';
import { once } from 'node:events';
import { pp2Init, pp2FreshMs } from '../pp2.ts';
import { ppBootWarmCount } from '../bootwarm.ts';

const KEY = 'k'.repeat(24);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

test('boot warmer count: explicit env wins (0 = off), weak boxes default to off', () => {
  assert.equal(ppBootWarmCount({}, 4), 40, 'healthy box default');
  assert.equal(ppBootWarmCount({}, 1), 0, '1 vCPU defaults off');
  assert.equal(ppBootWarmCount({ PP_LOW_CPU: '1' }, 8), 0, 'low-cpu flag defaults off');
  assert.equal(ppBootWarmCount({ PP_DOWNLOAD_NODE: '1' }, 8), 0, 'download node defaults off');
  assert.equal(ppBootWarmCount({ PP_WARM_NEWEST: '0' }, 8), 0, 'explicit 0 is honored (was the Number()||40 bug)');
  assert.equal(ppBootWarmCount({ PP_WARM_NEWEST: '1' }, 1), 1, 'explicit value opts a weak box in');
  assert.equal(ppBootWarmCount({ PP_WARM_NEWEST: '80' }, 1), 80);
});

test('bot call bookkeeping does not mark the catalog fresh (no leader re-push storm)', async () => {
  process.env.PP_BOT_API_KEY = KEY;
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'softmut-test-')); let seq = 900;
  const api = async (t, method) => { if (method === 'getMe') return { id: 404, is_bot: true }; if (method === 'getChatMember') return { status: 'administrator' }; if (method === 'getUpdates') return []; return { message_id: ++seq }; };
  const app = express(); app.use(express.json()); const allow = () => true;
  pp2Init({ app, dataPath: (n) => path.join(tmp, n), token: () => 'fixture-main', apiRoot: 'https://invalid.example', storageChat: () => '-100999',
    ownerIds: () => new Set([1]), requireAdmin: allow, requireOwner: allow, telegramEnabled: true, adminUrl: '', getMtproto: async () => null, sim: () => null,
    autoJobs: false, readerOptions: { now: () => 10_000, env: {}, telegram: api, copySpacingMs: 0 } }, () => false);
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening');
  const base = 'http://127.0.0.1:' + sv.address().port;
  const raw = (p, b) => fetch(base + p, { method: 'POST', headers: { 'content-type': 'application/json', 'x-bot-key': KEY }, body: JSON.stringify(b) }).then(async (r) => ({ status: r.status, ...(await r.json()) }));
  const op = (b) => fetch(base + '/api/admin/v2/op', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(b) }).then(async (r) => ({ status: r.status, ...(await r.json()) }));
  try {
    assert.equal((await op({ op: 'bot.save', id: 'main', kind: 'main', label: 'Main' })).status, 200);
    assert.equal((await op({ op: 'bot.save', id: 'h1', kind: 'helper', parent: 'main' })).status, 200);
    await sleep(5);
    const f0 = pp2FreshMs();
    // the bot call log is bookkeeping: written and served, but the catalog freshness must not move
    const c1 = await raw('/api/bot/v2/call', { botId: 'h1', chat: '-100501', text: 'video chahiye' });
    assert.equal(c1.status, 200);
    await sleep(5);
    assert.equal(pp2FreshMs(), f0, 'call write did not bump freshness');
    assert.equal((await raw('/api/bot/v2/calls', { botId: 'main' })).calls.length, 1, 'call was still recorded');
    const c2 = await raw('/api/bot/v2/call/done', { botId: 'main', id: c1.id });
    assert.equal(c2.status, 200);
    await sleep(5);
    assert.equal(pp2FreshMs(), f0, 'call/done did not bump freshness either');
    // a real catalog write still advances freshness, so the leader pushes it
    assert.equal((await op({ op: 'node.create', name: 'Real course' })).status, 200);
    assert.ok(pp2FreshMs() > f0, 'real write bumps freshness');
  } finally { delete process.env.PP_BOT_API_KEY; sv.close(); rmSync(tmp, { recursive: true, force: true }); }
});
