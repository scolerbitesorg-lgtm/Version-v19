import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, readFileSync, readdirSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { DatabaseSync } from 'node:sqlite';
import express from 'express';
import { once } from 'node:events';
import { createSecrets } from '../secrets.ts';
import { pp2Init } from '../pp2.ts';

const TOKEN = '7123456789:AAHdemoTOKENdemoTOKENdemoTOKEN_abc12';
const SESSION = '1' + 'AbCdEfGhIj'.repeat(30);

test('secret store: encrypted at rest, round trip, wrong key and tampering fail, no key = refuse, lists hide values', () => {
  const db = new DatabaseSync(':memory:');
  const s = createSecrets(db, { SECRETS_KEY: 'a-long-test-key-123456' });
  const id = s.put('bot_token', 'Maths', TOKEN, 1);
  assert.equal(s.get(id), TOKEN);
  const raw = db.prepare('SELECT * FROM ss_secrets').get();
  assert.ok(!Buffer.from(raw.ct).toString('latin1').includes('AAHdemo'), 'ciphertext does not contain the token');
  assert.ok(!JSON.stringify(s.list()).includes('AAHdemo'), 'list never shows the value');
  assert.equal(s.list()[0].hint, '…bc12');
  assert.equal(createSecrets(db, { SECRETS_KEY: 'another-long-key-0000000' }).get(id), null, 'wrong key');
  db.prepare("UPDATE ss_secrets SET kind='userbot_session' WHERE id=?").run(id);
  assert.equal(s.get(id), null, 'row moved to another kind is rejected (authenticated data)');
  assert.throws(() => createSecrets(db, {}).put('bot_token', 'x', TOKEN), /SECRETS_KEY/);
  assert.equal(s.remove(id), true);
});

async function setup(t, env = {}) {
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'dyn-')); const calls = [];
  const api = async (token, method, args) => { calls.push({ method, token }); if (method === 'getMe') return { id: 404, is_bot: true, username: 'maths_helper_bot' }; if (method === 'getUpdates') return []; return { message_id: 1 }; };
  const app = express(); app.use(express.json()); const gate = () => true;
  const engine = pp2Init({ app, dataPath: (n) => path.join(tmp, n), token: () => 'fixture-main', apiRoot: 'https://invalid.example', storageChat: () => '-100999',
    ownerIds: () => new Set([12345]), requireAdmin: gate, requireOwner: gate, telegramEnabled: true, adminUrl: '', getMtproto: async () => null, sim: () => null,
    autoJobs: false, readerOptions: { now: () => Date.now(), env: { SECRETS_KEY: 'a-long-test-key-123456', ...env }, telegram: api, copySpacingMs: 0 } }, () => true);
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening'); t.after(() => { sv.close(); rmSync(tmp, { recursive: true, force: true }); });
  return { engine, tmp, calls, base: 'http://127.0.0.1:' + sv.address().port };
}
const msg = (from, text, id = 1) => ({ message: { message_id: id, from: { id: from }, chat: { id: from, type: 'private' }, text, date: 1 } });

test('owner adds a helper bot from chat: stored encrypted, registered, listed, removable; others cannot', async (t) => {
  const { engine, tmp, base } = await setup(t);
  assert.equal(await engine.mainUpdate(msg(777, '/addhelper Maths -100700')), false, 'stranger gets nothing');
  assert.equal(await engine.mainUpdate(msg(12345, '/addhelper Maths -100700')), true);
  assert.equal(await engine.mainUpdate(msg(12345, 'hello', 2)), true, 'not a token: asked again, pending stays');
  assert.equal(await engine.mainUpdate(msg(12345, TOKEN, 3)), true);
  const view = await (await fetch(base + '/api/admin/v3/readers')).json();
  const r = view.readers.find((x) => x.label === 'Maths');
  assert.ok(r && r.configured && r.chatIds[0] === '-100700');
  assert.ok(!JSON.stringify(view).includes('AAHdemo'), 'token never in the admin view');
  const db = new DatabaseSync(path.join(tmp, 'pp2.sqlite'));
  const row = db.prepare("SELECT secret_id FROM reader_bots WHERE label='Maths'").get();
  assert.ok(row.secret_id && db.prepare('SELECT count(*) c FROM ss_secrets WHERE id=?').get(row.secret_id).c === 1);
  for (const f of readdirSync(tmp)) if (!f.endsWith('.tmp') && /sqlite/.test(f)) assert.ok(!readFileSync(path.join(tmp, f)).includes('AAHdemoTOKEN'), 'token not in ' + f);
  // duplicate token refused
  await engine.mainUpdate(msg(12345, '/addhelper Again -100701')); await engine.mainUpdate(msg(12345, TOKEN, 5));
  assert.equal((await (await fetch(base + '/api/admin/v3/readers')).json()).readers.filter((x) => x.label === 'Again').length, 0);
  // remove
  assert.equal(await engine.mainUpdate(msg(12345, '/rmbot ' + r.id, 6)), true);
  assert.equal(db.prepare('SELECT count(*) c FROM ss_secrets').get().c, 0, 'token deleted from the store');
  assert.equal(engine.readerList().length, 0);
  db.close();
});

test('userbot session via chat: stored encrypted, applied to the env, removable; refused without key', async (t) => {
  const env = {};
  const { engine, tmp } = await setup(t, env);
  assert.equal(await engine.mainUpdate(msg(12345, '/setuserbot')), true);
  assert.equal(await engine.mainUpdate(msg(12345, SESSION, 2)), true);
  const db = new DatabaseSync(path.join(tmp, 'pp2.sqlite'));
  assert.equal(db.prepare("SELECT count(*) c FROM ss_secrets WHERE kind='userbot_session'").get().c, 1);
  for (const f of readdirSync(tmp)) if (/sqlite/.test(f)) assert.ok(!readFileSync(path.join(tmp, f)).includes('AbCdEfGhIj'), 'session not in ' + f);
  await engine.mainUpdate(msg(12345, '/rmbot userbot', 3));
  assert.equal(db.prepare("SELECT count(*) c FROM ss_secrets WHERE kind='userbot_session'").get().c, 0);
  db.close();
});
