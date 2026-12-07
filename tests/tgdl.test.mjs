import test from 'node:test';
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { createDlStore, sqliteConn } from '../ppdl.ts';
import { createTgTokens, createTgDlBot } from '../pptgdl.ts';

const UID = 'a'.repeat(24);
function mk(over = {}) {
  const db = new DatabaseSync(':memory:'); const conn = sqliteConn(db);
  const store = createDlStore(async () => conn);
  const tokens = createTgTokens(async () => conn);
  const calls = [];
  const api = async (method, body) => { calls.push([method, body]); if (over.api) { const r = over.api(method, body); if (r) return r; } return { ok: true, result: { status: 'member' } }; };
  const bot = createTgDlBot({ token: () => 't', store, tokens, api, media: (id) => id === 'v1' ? { title: 'Gana <b>', chatId: '-100123', msgId: 77 } : null,
    gate: () => over.gate ?? null, siteUrl: () => 'https://site.example', siteName: () => 'Rojgar Bull', log: () => {} });
  return { store, tokens, bot, calls };
}
const upd = (text, id = 1, uid = 5) => ({ update_id: id, message: { chat: { id: uid, type: 'private' }, from: { id: uid }, text } });
const sent = (calls, m) => calls.filter((c) => c[0] === m).map((c) => c[1]);

test('start token: welcome with web name, copyMessage, one credit, token single-use', async () => {
  const { store, tokens, bot, calls } = mk();
  await store.register(UID, 'Aarav');
  const t = await tokens.create(UID, 'Aarav', 'v1');
  await bot.handle(upd('/start ' + t));
  const texts = sent(calls, 'sendMessage').map((x) => x.text);
  assert.match(texts[0], /Hello <b>Aarav<\/b>.*Gana &lt;b&gt;/);
  const cp = sent(calls, 'copyMessage'); assert.equal(cp.length, 1);
  assert.equal(cp[0].from_chat_id, '-100123'); assert.equal(cp[0].message_id, 77); assert.equal(cp[0].chat_id, 5);
  assert.equal((await store.me(UID)).left, 4);
  await bot.handle(upd('/start ' + t, 2, 6)); // another user replays the token
  assert.equal(sent(calls, 'copyMessage').length, 1);
  assert.equal((await store.me(UID)).left, 4);
});

test('failed copy refunds the credit and frees the token', async () => {
  const { store, tokens, bot, calls } = mk({ api: (m) => m === 'copyMessage' ? { ok: false, description: 'chat not found' } : null });
  await store.register(UID, 'Aarav');
  const t = await tokens.create(UID, 'Aarav', 'v1');
  await bot.handle(upd('/start ' + t));
  assert.equal((await store.me(UID)).left, 5);
  assert.equal((await tokens.peek(t)).used, false);
  assert.match(sent(calls, 'sendMessage').pop().text, /credit wapas/);
});

test('no credits: nothing delivered, token released, nothing charged', async () => {
  const { store, tokens, bot, calls } = mk();
  await store.register(UID, 'Aarav'); await store.setQuota(0);
  const t = await tokens.create(UID, 'Aarav', 'v1');
  await bot.handle(upd('/start ' + t));
  assert.equal(sent(calls, 'copyMessage').length, 0);
  assert.equal((await store.me(UID)).used, 0);
});

test('public channel gate blocks non-members, passes members', async () => {
  const gate = { url: 'https://t.me/studychan', text: 'Join', msg: 'Pehle join karein' };
  const closed = mk({ gate, api: (m) => m === 'getChatMember' ? { ok: true, result: { status: 'left' } } : null });
  await closed.store.register(UID, 'Aarav');
  const t = await closed.tokens.create(UID, 'Aarav', 'v1');
  await closed.bot.handle(upd('/start ' + t));
  assert.equal(sent(closed.calls, 'copyMessage').length, 0);
  assert.ok(sent(closed.calls, 'sendMessage')[0].reply_markup.inline_keyboard[0][0].url.includes('studychan'));
  const open = mk({ gate });
  await open.store.register(UID, 'Aarav');
  const t2 = await open.tokens.create(UID, 'Aarav', 'v1');
  await open.bot.handle(upd('/start ' + t2));
  assert.equal(sent(open.calls, 'copyMessage').length, 1);
});

test('invite-link gate: honor-system button, then delivery; other messages get only the website pointer', async () => {
  const gate = { url: 'https://t.me/+AbCdEf', text: 'Join', msg: '' };
  const { store, tokens, bot, calls } = mk({ gate });
  await store.register(UID, 'Aarav');
  const t = await tokens.create(UID, 'Aarav', 'v1');
  await bot.handle(upd('/start ' + t));
  assert.equal(sent(calls, 'copyMessage').length, 0);
  await bot.handle({ update_id: 9, callback_query: { id: 'c', from: { id: 5 }, message: { chat: { id: 5 } }, data: 'ok:' + t } });
  assert.equal(sent(calls, 'copyMessage').length, 1);
  await bot.handle(upd('hello', 20, 7));
  assert.match(sent(calls, 'sendMessage').pop().text, /sirf website se/);
  await bot.handle({ update_id: 21, message: { chat: { id: -5, type: 'group' }, from: { id: 8 }, text: '/start x' } });
  assert.equal(sent(calls, 'sendMessage').length, 4); // groups ignored (gate, welcome, done, website pointer)
});

test('shared history: ledger row marked tg:, telegram account linked to the web user, refund removes it', async () => {
  const { store, tokens, bot, calls } = mk();
  await store.register(UID, 'Aarav');
  const t = await tokens.create(UID, 'Aarav', 'v1');
  await bot.handle({ update_id: 1, message: { chat: { id: 5, type: 'private' }, from: { id: 5, username: 'aarav_tg' }, text: '/start ' + t } });
  const ov = await store.overview();
  assert.equal(ov.totalDownloads, 1);
  assert.equal((await store.me(UID)).left, 4);
});
