import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { DatabaseSync } from 'node:sqlite';
import express from 'express';
import { once } from 'node:events';
import { pp2Init } from '../pp2.ts';

const KEY = 'k'.repeat(24);
const PNG = 'data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==';

test('hub settings, bot tree, connections (one chat -> one hub), bot-facing API, calls', async () => {
  process.env.PP_BOT_API_KEY = KEY;
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'bots-test-')); let seq = 900;
  const api = async (t, method) => { if (method === 'getMe') return { id: 404, is_bot: true }; if (method === 'getChatMember') return { status: 'administrator' }; if (method === 'getUpdates') return []; return { message_id: ++seq }; };
  const app = express(); app.use(express.json({ limit: '1mb' })); const allow = () => true;
  pp2Init({ app, dataPath: (n) => path.join(tmp, n), token: () => 'fixture-main', apiRoot: 'https://invalid.example', storageChat: () => '-100999',
    ownerIds: () => new Set([1]), requireAdmin: allow, requireOwner: allow, telegramEnabled: true, adminUrl: '', getMtproto: async () => null, sim: () => null,
    autoJobs: false, readerOptions: { now: () => 10_000, env: {}, telegram: api, copySpacingMs: 0 } }, () => false);
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening');
  const base = 'http://127.0.0.1:' + sv.address().port;
  const raw = async (p, b, key = KEY) => { const r = await fetch(base + p, b ? { method: 'POST', headers: { 'content-type': 'application/json', ...(key ? { 'x-bot-key': key } : {}) }, body: JSON.stringify(b) } : { headers: key ? { 'x-bot-key': key } : {} }); return { status: r.status, ...(await r.json().catch(() => ({}))) }; };
  const j = (p) => fetch(base + p).then((r) => r.json());
  const op = (b) => fetch(base + '/api/admin/v2/op', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(b) }).then(async (r) => ({ status: r.status, ...(await r.json()) }));
  const db = new DatabaseSync(path.join(tmp, 'pp2.sqlite'));
  try {
    // --- hub settings + images ---
    assert.equal((await op({ op: 'hub.save', slug: 'sw', title: 'SW Hub', desc: 'Skill & work', logo: PNG, banner: 'https://img.example/b.jpg', accent: '#112233', accent2: '#445566' })).status, 200);
    assert.equal((await op({ op: 'hub.save', slug: 'bad', title: 'Bad', logo: 'data:text/html;base64,AAAA' })).status, 400);
    assert.equal((await op({ op: 'hub.save', slug: 'bad', title: 'Bad', logo: 'javascript:alert(1)' })).status, 400);
    assert.equal((await op({ op: 'hub.save', slug: 'bad', title: 'Bad', logo: 'data:image/png;base64,' + 'A'.repeat(300_000) })).status, 400);
    assert.equal((await op({ op: 'hub.save', slug: 'sw', title: 'SW Hub', visible: true })).status, 200); // a bare save (like /hubadd) keeps desc, logo, banner
    let hubs = await j('/api/v2/hubs'); const sw = hubs.hubs.find((h) => h.slug === 'sw');
    assert.equal(sw.desc, 'Skill & work'); assert.match(sw.logo, /^\/api\/v2\/hub-img\/sw\/logo\?v=/); assert.equal(sw.banner, 'https://img.example/b.jpg'); assert.equal(sw.accent2, '#445566');
    assert.ok(!JSON.stringify(hubs).includes('base64'), 'list payload carries no data URLs');
    const img = await fetch(base + '/api/v2/hub-img/sw/logo'); assert.equal(img.status, 200); assert.equal(img.headers.get('content-type'), 'image/png'); assert.ok((await img.arrayBuffer()).byteLength > 20);
    assert.equal((await fetch(base + '/api/v2/hub-img/sw/banner', { redirect: 'manual' })).status, 302);
    assert.equal((await fetch(base + '/api/v2/hub-img/bwa/logo')).status, 404);
    const adm = await j('/api/admin/v2/hubs'); assert.equal(adm.hubs.find((h) => h.slug === 'sw').videos, 0);

    // --- auth of the bot API ---
    assert.equal((await raw('/api/bot/v2/hubs', null, '')).status, 403);
    assert.equal((await raw('/api/bot/v2/hubs', null, 'wrong'.repeat(5))).status, 403);
    assert.deepEqual((await raw('/api/bot/v2/hubs')).hubs.map((h) => h.slug), ['bwa', 'sw']);

    // --- bot tree rules ---
    assert.equal((await op({ op: 'bot.save', id: 'main', kind: 'main', label: 'Main' })).status, 200);
    assert.equal((await op({ op: 'bot.save', id: 'main2', kind: 'main' })).status, 400, 'only one main bot');
    assert.equal((await op({ op: 'bot.save', id: 'neha', kind: 'admin', label: 'Neha', teacher: 'Neha Ma\'am' })).status, 200);
    assert.equal((await op({ op: 'bot.save', id: 'h1', kind: 'helper', parent: 'neha' })).status, 200);
    assert.equal((await op({ op: 'bot.save', id: 'h2', kind: 'helper', parent: 'h1' })).status, 400, 'helper parent must be an admin');
    assert.equal((await op({ op: 'bot.save', id: 'w1', kind: 'worker', hub: 'zzz' })).status, 400);
    assert.equal((await op({ op: 'bot.save', id: 'w1', kind: 'worker', hub: 'sw' })).status, 200);
    assert.equal((await op({ op: 'bot.del', id: 'neha' })).status, 400, 'bot with children cannot be removed');
    const bots = (await j('/api/admin/v2/bots')).bots; assert.equal(bots.find((b) => b.id === 'h1').parent, 'neha'); assert.equal(bots.find((b) => b.id === 'h1').depth, 2); assert.equal(bots.find((b) => b.id === 'neha').parent, 'main');

    // --- chat added: choose a hub; videos go only there ---
    const added = await raw('/api/bot/v2/chat-added', { botId: 'neha', chat: '-100501', title: 'Neha batch', type: 'supergroup' });
    assert.equal(added.state, 'choose'); assert.deepEqual(added.hubs.map((h) => h.slug), ['bwa', 'sw']);
    assert.equal((await raw('/api/bot/v2/ingest', { botId: 'neha', chat: '-100501', message: { message_id: 1, video: { file_id: 'f', file_unique_id: 'u1', duration: 5 } } })).error, 'not_connected', 'nothing is stored before a hub is chosen');
    assert.equal((await raw('/api/bot/v2/choose-hub', { botId: 'neha', chat: '-100501', hub: 'nope' })).status, 400);
    const ch = await raw('/api/bot/v2/choose-hub', { botId: 'neha', chat: '-100501', hub: 'sw', name: 'Neha Maths' });
    assert.equal(ch.state, 'connected'); assert.equal(ch.hub, 'sw');
    const node = db.prepare("SELECT map FROM sources WHERE chat='-100501'").get().map; assert.equal(db.prepare('SELECT hub FROM nodes WHERE id=?').get(node).hub, 'sw');
    assert.equal(db.prepare("SELECT teacher FROM sources WHERE chat='-100501'").get().teacher, "Neha Ma'am");
    // the link is fixed: choosing another hub from the bot is refused, chat-added again says connected
    assert.match((await raw('/api/bot/v2/choose-hub', { botId: 'neha', chat: '-100501', hub: 'bwa' })).error, /already_connected:sw/);
    assert.equal((await raw('/api/bot/v2/chat-added', { botId: 'h1', chat: '-100501', title: 'Neha batch' })).state, 'connected');
    // bot with a default hub connects at once
    const w = await raw('/api/bot/v2/chat-added', { botId: 'w1', chat: '-100502', title: 'Worker chat' }); assert.equal(w.state, 'connected'); assert.equal(w.hub, 'sw'); assert.equal(w.auto, true);

    // --- ingest: queued for the connected chat, scoped to its hub, no second copy when the bot already copied to storage ---
    const msg = { message_id: 7, caption: 'Lecture 1', video: { file_id: 'f7', file_unique_id: 'u7', duration: 60, file_size: 1000, width: 640, height: 360 } };
    const ing = await raw('/api/bot/v2/ingest', { botId: 'h1', chat: '-100501', message: msg, storageMessageId: 4242 });
    assert.equal(ing.queued, true); assert.equal(ing.hub, 'sw');
    const q = db.prepare("SELECT payload FROM queue WHERE chat='-100501' AND msg=7").get(); assert.ok(q); assert.equal(JSON.parse(q.payload).stg, 4242);
    assert.equal((await raw('/api/bot/v2/ingest', { botId: 'h1', chat: '-100501', message: { message_id: 8, text: 'hi' } })).queued, false);
    assert.equal((await raw('/api/bot/v2/ingest', { botId: 'ghost', chat: '-100501', message: msg })).error, 'unknown_bot');
    // admin can move a connection to bwa explicitly (a new course is not created there)
    assert.equal((await op({ op: 'conn.move', chat: '-100502', hub: 'bwa' })).status, 200);
    assert.equal((await j('/api/admin/v2/connections')).connections.find((c) => c.chat === '-100502').hub, 'bwa');
    assert.equal((await j('/api/admin/v2/connections')).connections.find((c) => c.chat === '-100501').hubTitle, 'SW Hub');

    // --- calls: helper -> its admin; main sees everything ---
    const c1 = await raw('/api/bot/v2/call', { botId: 'h1', chat: '-100501', text: 'Sir, 3rd chapter ka video chahiye' }); assert.equal(c1.to, 'neha');
    assert.equal((await raw('/api/bot/v2/calls', { botId: 'neha' })).calls.length, 1);
    assert.equal((await raw('/api/bot/v2/calls', { botId: 'w1' })).calls.length, 0, 'other bots do not see it');
    assert.equal((await raw('/api/bot/v2/calls', { botId: 'main' })).calls.length, 1, 'main sees every call');
    assert.equal((await raw('/api/bot/v2/call/done', { botId: 'w1', id: c1.id })).status, 400);
    assert.equal((await raw('/api/bot/v2/call/done', { botId: 'neha', id: c1.id })).status, 200);
    assert.equal((await raw('/api/bot/v2/calls', { botId: 'main' })).calls.length, 0);
    assert.equal((await j('/api/admin/v2/calls')).calls[0].status, 'done');
  } finally { delete process.env.PP_BOT_API_KEY; db.close(); sv.close(); rmSync(tmp, { recursive: true, force: true }); }
});
