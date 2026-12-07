import test from 'node:test';
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import fs from 'node:fs';
import { createUserbot, mediaFromUserbotMessage, botApiChatId } from '../userbot.ts';

const big = (id, size, extra = {}) => ({ id, message: 'Course: SSC\nSubject: Maths\nTopic: Algebra', peerId: { channelId: 1234567890 }, out: false,
  document: { id: 987654321012345n, size: BigInt(Math.round(size)), mimeType: 'video/mp4', attributes: [{ className: 'DocumentAttributeVideo', duration: 3601.4, w: 1280, h: 720 }, { fileName: 'lec1.mp4' }] }, ...extra });

test('userbot message to ingest media: big sizes, ids, caption kept', () => {
  const m = mediaFromUserbotMessage(big(5, 1.8 * 1024 ** 3));
  assert.equal(m.kind, 'v'); assert.equal(m.fuid, 'd987654321012345'); assert.equal(m.size, Math.round(1.8 * 1024 ** 3));
  assert.equal(m.dur, 3601); assert.equal(m.w, 1280); assert.equal(m.fname, 'lec1.mp4');
  assert.equal(botApiChatId({ channelId: 1234567890n }), '-1001234567890');
  assert.equal(botApiChatId({ chatId: 55 }), '-55');
  assert.equal(botApiChatId({ userId: 9 }), '');
  assert.equal(mediaFromUserbotMessage(big(6, 10, { document: { id: 1n, size: 10n, mimeType: 'image/png', attributes: [] } })), null);
  assert.equal(mediaFromUserbotMessage(big(7, 10, { noforwards: true })), null, 'protected content skipped');
});

test('live watcher lists new posts silently: only watched chats, only videos, never sends anything', () => {
  const db = new DatabaseSync(':memory:'); const posts = []; const sent = [];
  const handlers = [];
  const fake = { addEventHandler: (f) => handlers.push(f), removeEventHandler: () => handlers.pop(),
    sendMessage: (...a) => sent.push(a), forwardMessages: (...a) => sent.push(a) };
  const u = createUserbot({ db, env: {}, makeClient: async () => fake, botUsername: async () => 'bot',
    watchChats: () => ['-1001234567890'], onPost: (c, m, media, cap) => posts.push([c, m, media.size, cap]) });
  assert.equal(u.handleEvent({ message: big(11, 150 * 1024 ** 2) }), true);
  assert.equal(u.handleEvent({ message: big(12, 1, { peerId: { channelId: 999 } }) }), false, 'unwatched chat');
  assert.equal(u.handleEvent({ message: big(13, 1, { out: true }) }), true, 'hub-v15: the userbot own posts are listed too (backup batches are reposted by this account)');
  assert.equal(u.handleEvent({ message: { id: 14, message: 'hello', peerId: { channelId: 1234567890 } } }), false, 'text only');
  assert.equal(u.handleEvent({ message: big(15, 1, { peerId: { userId: 5 } }) }), false, 'private chat');
  assert.deepEqual(posts, [['-1001234567890', 11, 150 * 1024 ** 2, 'Course: SSC\nSubject: Maths\nTopic: Algebra'], ['-1001234567890', 13, 1, 'Course: SSC\nSubject: Maths\nTopic: Algebra']]);
  assert.deepEqual(sent, []);
});

test('watcher attaches once, detaches on stop (leader change)', async () => {
  const db = new DatabaseSync(':memory:'); const hs = [];
  const fake = { addEventHandler: (f) => hs.push(f), removeEventHandler: () => hs.pop() };
  const u = createUserbot({ db, env: {}, makeClient: async () => fake, botUsername: async () => 'b', watchChats: () => [], onPost: () => {} });
  assert.equal(await u.ensureWatch(), true); assert.equal(await u.ensureWatch(), true);
  assert.equal(hs.length, 1); assert.equal(u.isWatching(), true);
  u.stopWatch(); assert.equal(hs.length, 0); assert.equal(u.isWatching(), false);
});

test('source chats get no bot status messages unless SRC_STATUS=1 is set on purpose', () => {
  const src = fs.readFileSync(new URL('../pp2.ts', import.meta.url), 'utf8');
  assert.match(src, /function statusOn\(\) \{ return String\(process\.env\.SRC_STATUS \|\| ''\) === '1' && siteCfg\(\)\.srcStatus === true; \}/);
  assert.match(src, /srcStatus: false,/);
});

import { mkdtempSync, rmSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import express from 'express';
import { once } from 'node:events';
import { pp2Init, pp2HandleUpdate } from '../pp2.ts';

test('video posted in the storage channel lists on the web at once and the bot sends nothing', async (t) => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'ss-silent-'));
  const realFetch = globalThis.fetch; const botCalls = [];
  globalThis.fetch = async (url, init) => {
    if (String(url).startsWith('https://tg.invalid')) { botCalls.push(String(url).split('/').pop()); return new Response(JSON.stringify({ ok: true, result: { message_id: 1 } })); }
    return realFetch(url, init);
  };
  const app = express(); const gate = () => true;
  pp2Init({ app, dataPath: (n) => path.join(tmp, n), token: () => 'tok', apiRoot: 'https://tg.invalid', storageChat: () => '-100999',
    ownerIds: () => new Set([1]), requireAdmin: gate, requireOwner: gate, telegramEnabled: true, adminUrl: '', getMtproto: async () => null, sim: () => null, autoJobs: false }, () => false);
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening');
  t.after(() => { sv.close(); globalThis.fetch = realFetch; rmSync(tmp, { recursive: true, force: true }); });
  const home = async () => (await (await realFetch(`http://127.0.0.1:${sv.address().port}/api/v2/home`)).json());
  assert.equal((await home()).latest.length, 0);
  const t0 = Date.now();
  await pp2HandleUpdate({ update_id: 1, channel_post: { message_id: 77, chat: { id: -100999, type: 'channel', title: 'Storage' },
    video: { file_id: 'BAACAgUAAx0CVtestFileIdAAAA', file_unique_id: 'uniq77', duration: 5400, file_size: 1_700_000_000, mime_type: 'video/mp4' }, caption: 'Big lecture', date: 1 } });
  let n = 0; for (let i = 0; i < 40 && !n; i++) { await new Promise((r) => setTimeout(r, 50)); n = (await home()).latest.length; }
  assert.equal(n, 1, 'listed');
  assert.ok(Date.now() - t0 < 2000, 'instant');
  await new Promise((r) => setTimeout(r, 400));
  assert.deepEqual(botCalls.filter((x) => /^(sendMessage|copyMessage|sendVideo|editMessageText|answerCallbackQuery)$/.test(x)), [], 'no bot messages');
});

test('catch-up scan finds new videos without any event, skips text only, sends nothing, marks first look as history', async () => {
  const db = new DatabaseSync(':memory:'); const posts = []; const sent = [];
  const chat = '-1001234567890';
  const msgs = [big(5, 10), { id: 6, message: 'hi', peerId: { channelId: 1234567890 } }, big(7, 20), big(8, 30, { out: true }), big(9, 40)];
  const fake = { sendMessage: (...a) => sent.push(a), forwardMessages: (...a) => sent.push(a),
    iterMessages: async function* (_p, o) {
      const list = o.minId ? msgs.filter((m) => m.id > o.minId) : [...msgs].reverse().slice(0, o.limit);
      for (const m of o.reverse ? list : list) yield m;
    } };
  let known = 0;
  const u = createUserbot({ db, env: {}, makeClient: async () => fake, botUsername: async () => 'b', watchChats: () => [chat],
    lastKnown: () => known, onPost: (c, m, media, cap, hist) => posts.push([m, !!hist]) });
  assert.equal(await u.catchUp(), 4);                              // first look: 5,7,8,9 as history (hub-v15: 8 is out, still listed)
  assert.deepEqual(posts.map((p) => p[0]).sort(), [5, 7, 8, 9]); assert.ok(posts.every((p) => p[1] === true));
  posts.length = 0; known = 7;
  await u.catchUp();                                               // 8,9 are new (not history); 5,7 only re-listed as history (queue ignores them)
  assert.ok(posts.some((p) => p[0] === 9 && p[1] === false));
  assert.ok(posts.some((p) => p[0] === 8 && p[1] === false), 'hub-v15: out message above the known id arrives live');
  assert.ok(posts.filter((p) => p[0] <= 7).every((p) => p[1] === true));
  assert.deepEqual(sent, []);
});
