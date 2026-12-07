import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { DatabaseSync } from 'node:sqlite';
import express from 'express';
import { once } from 'node:events';
import { pp2Init } from '../pp2.ts';

const post = (id, caption) => ({ update_id: 5000 + id, channel_post: { message_id: id, chat: { id: -100700, type: 'channel', title: 'Teacher slot' },
  video: { file_id: `f_${id}`, file_unique_id: `u_${id}`, duration: 600, file_size: 90_000_000, width: 1280, height: 720 }, caption, date: 1 } });

test('hubs: bwa default = current site, hub scoping, slot binding keeps teacher videos inside the hub', async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'hub-test-')); let now = 10_000; let polls = [], seq = 900;
  const api = async (token, method) => {
    if (method === 'getMe') return { id: 404, is_bot: true }; if (method === 'getChatMember') return { status: 'administrator' };
    if (method === 'getUpdates') { const s = polls; polls = []; return s; } return { message_id: ++seq };
  };
  const app = express(); app.use(express.json()); const allow = () => true;
  const engine = pp2Init({ app, dataPath: (n) => path.join(tmp, n), token: () => 'fixture-main', apiRoot: 'https://invalid.example', storageChat: () => '-100999',
    ownerIds: () => new Set([1]), requireAdmin: allow, requireOwner: allow, telegramEnabled: true, adminUrl: '', getMtproto: async () => null, sim: () => null,
    autoJobs: false, readerOptions: { now: () => now, env: { AUTO_PUBLISH: '1', TELEGRAM_READER_HELPER_TOKEN: 'fixture-helper-bot' }, telegram: api, copySpacingMs: 0 } }, () => false);
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening');
  const base = 'http://127.0.0.1:' + sv.address().port;
  const j = async (p, b) => (await fetch(base + p, b ? { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(b) } : {})).json();
  const op = (b) => fetch(base + '/api/admin/v2/op', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(b) }).then(async (r) => ({ status: r.status, ...(await r.json()) }));
  const db = new DatabaseSync(path.join(tmp, 'pp2.sqlite'));
  try {
    // 1. default: only bwa, no visible change, no second hub
    let hubs = await j('/api/v2/hubs'); assert.deepEqual(hubs.hubs.map((h) => h.slug), ['bwa']);
    assert.equal((await fetch(base + '/api/v2/home?hub=nope')).status, 404, 'unknown hub is a 404');
    const bwaCourse = (await op({ op: 'node.create', name: 'SSC old course' })).id; assert.ok(bwaCourse);
    assert.equal(db.prepare('SELECT hub FROM nodes WHERE id=?').get(bwaCourse).hub, null, 'plain courses stay bwa (NULL)');

    // 2. validation + save
    assert.equal((await op({ op: 'hub.save', slug: 'Bad Slug!', title: 'x' })).status, 400);
    assert.equal((await op({ op: 'hub.save', slug: 'maths', title: 'Maths', layout: 'nope' })).status, 400);
    assert.equal((await op({ op: 'hub.save', slug: 'maths', title: 'Maths', icon: 'javascript:alert(1)' })).status, 400);
    assert.equal((await op({ op: 'hub.save', slug: 'maths', title: 'Maths', icon: '📐', accent: '#112233', ord: 2 })).status, 200);
    hubs = await j('/api/v2/hubs'); assert.deepEqual(hubs.hubs.map((h) => h.slug), ['bwa', 'maths']);

    // 3. a teacher slot: source chat -100700 -> new course inside hub maths (created once, teacher label stored)
    db.prepare("INSERT INTO sources(chat,title,type,status,added) VALUES('-100700','Teacher slot','channel','on',1)").run();
    assert.equal((await op({ op: 'slot.bind', chat: '-100700', hub: 'zzz' })).status, 400);
    const bound = await op({ op: 'slot.bind', chat: '-100700', hub: 'maths', teacher: 'Neha Ma\'am', name: 'Maths Foundation' });
    assert.equal(bound.status, 200);
    assert.equal(db.prepare('SELECT hub FROM nodes WHERE id=?').get(bound.target).hub, 'maths');
    assert.equal(db.prepare("SELECT teacher FROM sources WHERE chat='-100700'").get().teacher, "Neha Ma'am");
    // a target from another hub is refused
    assert.equal((await op({ op: 'slot.bind', chat: '-100700', hub: 'maths', target: bwaCourse })).status, 400);
    // deleting a hub that has courses is refused
    assert.equal((await op({ op: 'hub.del', slug: 'maths' })).status, 400);
    assert.equal((await op({ op: 'hub.del', slug: 'bwa' })).status, 400);

    // 4. teacher bot video with a "Course:" caption for ANOTHER course still lands in the hub (caption course ignored for hub slots)
    await engine.mainUpdate({ callback_query: { id: 'a', from: { id: 1 }, message: { chat: { id: 1, type: 'private' } }, data: 'ppr:r:50:teacher' } });
    await engine.mainUpdate({ message: { from: { id: 50 }, chat: { id: 50, type: 'private' }, text: '/helperbot Helper TELEGRAM_READER_HELPER_TOKEN -100700' } });
    const rid = (await j('/api/admin/v3/readers')).readers.find((r) => r.label === 'Helper').id;
    polls = [post(1, 'Course: Some Other Batch\nSubject: Algebra\nTopic: Linear\nTitle: Lesson 1\n#001/5'), post(2, 'Lesson two no structure')];
    await engine.checkAndPoll(rid); now += 5500; await engine.notices();
    for (const b of (await j('/api/admin/v3/readers')).batches) await engine.publishQueued(b.id);
    const rows = db.prepare('SELECT title,folder FROM items WHERE removed=0').all();
    assert.equal(rows.length, 2);
    const hubOf = (id) => { let n = db.prepare('SELECT * FROM nodes WHERE id=?').get(id); while (n.parent) n = db.prepare('SELECT * FROM nodes WHERE id=?').get(n.parent); return n; };
    for (const r of rows) assert.equal(hubOf(r.folder).id, bound.target, r.title + ' must be inside the hub course');
    assert.ok(!db.prepare("SELECT 1 FROM nodes WHERE name='Some Other Batch'").get(), 'no stray course created');

    // 5. public scoping: bwa home has only bwa courses, hub home only its own; search scoped
    const hMaths = await j('/api/v2/home?hub=maths'); assert.equal(hMaths.site.name, 'Maths'); assert.deepEqual(hMaths.courses.map((c) => c.name), ['Maths Foundation']); assert.equal(hMaths.latest.length, 2);
    const hBwa = await j('/api/v2/home'); assert.ok(!hBwa.courses.some((c) => c.name === 'Maths Foundation')); assert.equal(hBwa.latest.length, 0);
    assert.equal((await j('/api/v2/q?s=lesson&hub=maths')).items.length >= 1, true);
    assert.equal((await j('/api/v2/q?s=lesson')).items.length, 0, 'bwa search does not leak hub videos');
    const adm = await j('/api/admin/v2/hubs'); assert.equal(adm.hubs.find((h) => h.slug === 'maths').slots.length, 1);

    // 6. move the course to bwa, then the empty hub can be deleted
    assert.equal((await op({ op: 'node.hub', id: bound.target, hub: 'bwa' })).status, 200);
    assert.equal((await op({ op: 'hub.del', slug: 'maths' })).status, 200);
    assert.deepEqual((await j('/api/v2/hubs')).hubs.map((h) => h.slug), ['bwa']);
  } finally { db.close(); sv.close(); rmSync(tmp, { recursive: true, force: true }); }
});

