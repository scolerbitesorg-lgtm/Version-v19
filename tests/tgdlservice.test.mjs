import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { DatabaseSync } from 'node:sqlite';
import { sqliteConn } from '../ppdl.ts';
import { createTgSvc, tgSecret } from '../tgdl-core.ts';

const UID = 'b'.repeat(24);
function mk() {
  const conn = sqliteConn(new DatabaseSync(':memory:'));
  const calls = [], hubCalls = [];
  const fetchImpl = async (url, init) => {
    hubCalls.push([String(url), init?.headers?.['x-tgdl-secret']]);
    const u = new URL(String(url));
    const media = u.searchParams.get('media');
    const body = { ok: true, siteName: 'Site X', siteUrl: 'https://site.x', gate: null };
    if (media) body.media = media === 'v1' ? { title: 'Lec 1', chatId: '-100', msgId: 9 } : null;
    return { ok: true, status: 200, json: async () => body };
  };
  const api = async (m, b) => { calls.push([m, b]); return { ok: true, result: { status: 'member' } }; };
  const svc = createTgSvc({ connect: async () => conn, token: 'TOK', hubUrl: 'https://site.x/', fetchImpl, api, log: () => {} });
  return { svc, calls, hubCalls };
}
const post = (port, path, body, headers = {}) => new Promise((ok, bad) => {
  const d = JSON.stringify(body);
  const r = http.request({ host: '127.0.0.1', port, path, method: 'POST', headers: { 'content-type': 'application/json', 'content-length': Buffer.byteLength(d), ...headers } }, (res) => { res.resume(); res.on('end', () => ok(res.statusCode)); });
  r.on('error', bad); r.end(d);
});
const wait = async (f) => { for (let i = 0; i < 100; i++) { if (f()) return; await new Promise((r) => setTimeout(r, 20)); } };

test('standalone service: webhook secret, delivery via shared store, media from hub, rollback-compatible secret', async () => {
  const { svc, calls, hubCalls } = mk();
  await svc.refreshConf();
  assert.equal(svc.conf().siteName, 'Site X');
  assert.equal(svc.secret, tgSecret('TOK')); // same derivation as the site nodes: Telegram secret stays valid on either side
  const server = http.createServer(svc.handler);
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const port = server.address().port;
  try {
    await svc.store.register(UID, 'Aarav');
    const t = await svc.tokens.create(UID, 'Aarav', 'v1');
    const upd = { update_id: 1, message: { chat: { id: 5, type: 'private' }, from: { id: 5 }, text: '/start ' + t } };
    assert.equal(await post(port, '/api/tgdl/hook', upd, { 'x-telegram-bot-api-secret-token': 'wrong' }), 403);
    assert.equal(calls.length, 0);
    assert.equal(await post(port, '/api/tgdl/hook', upd, { 'x-telegram-bot-api-secret-token': svc.secret }), 200);
    await wait(() => calls.some((c) => c[0] === 'copyMessage') && calls.filter((c) => c[0] === 'sendMessage').length >= 2);
    const cp = calls.filter((c) => c[0] === 'copyMessage');
    assert.equal(cp.length, 1); assert.equal(cp[0][1].from_chat_id, '-100'); assert.equal(cp[0][1].message_id, 9);
    assert.equal((await svc.store.me(UID)).left, 4); // quota lives in the shared store
    assert.ok(hubCalls.every((h) => h[1] === svc.secret));
    // unknown media: no delivery, no credit
    const t2 = await svc.tokens.create(UID, 'Aarav', 'nope');
    await post(port, '/api/tgdl/hook', { update_id: 2, message: { chat: { id: 6, type: 'private' }, from: { id: 6 }, text: '/start ' + t2 } }, { 'x-telegram-bot-api-secret-token': svc.secret });
    await wait(() => calls.some((c) => c[0] === 'sendMessage' && /available nahi/.test(String(c[1].text))));
    assert.equal(calls.filter((c) => c[0] === 'copyMessage').length, 1);
    assert.equal((await svc.store.me(UID)).left, 4);
    const h = await new Promise((r) => http.get({ host: '127.0.0.1', port, path: '/health' }, (res) => { let b = ''; res.on('data', (c) => (b += c)); res.on('end', () => r(JSON.parse(b))); }));
    assert.equal(h.ok, true); assert.equal(h.confOk, true);
  } finally { server.close(); }
});
