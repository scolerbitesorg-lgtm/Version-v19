import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import express from 'express';
import { once } from 'node:events';
import { gunzipSync } from 'node:zlib';
import { pp2Init } from '../pp2.ts';

async function setup(t, env = {}) {
  const tmp = mkdtempSync(path.join(os.tmpdir(), 'cb-'));
  let now = Date.UTC(2026, 11, 7, 0, 0); // 5:30 AM IST on 2026-12-07
  const calls = [], uploads = [];
  const api = async (token, method, args) => { calls.push({ method, args }); return { message_id: 1 }; };
  const uploadDoc = async (token, chatId, name, data, caption) => { uploads.push({ chatId, name, bytes: data.length, caption, json: JSON.parse(gunzipSync(data).toString('utf8')) }); return 500 + uploads.length; };
  const app = express(); app.use(express.json());
  const gate = () => true;
  const engine = pp2Init({ app, dataPath: (n) => path.join(tmp, n), token: () => 'fixture-main', apiRoot: 'https://invalid.example', storageChat: () => '-100999',
    ownerIds: () => new Set([12345]), requireAdmin: gate, requireOwner: gate, telegramEnabled: true, adminUrl: '', getMtproto: async () => null, sim: () => null,
    autoJobs: false, readerOptions: { now: () => now, env, telegram: api, uploadDoc, copySpacingMs: 0 } }, () => true);
  const sv = app.listen(0, '127.0.0.1'); await once(sv, 'listening'); t.after(() => { sv.close(); rmSync(tmp, { recursive: true, force: true }); });
  return { engine, calls, uploads, tick: (ms) => { now += ms; } };
}

test('daily catalog backup: posts once per day to PP_BACKUP_CHAT_ID, replaces the previous message', async (t) => {
  const { engine, calls, uploads, tick } = await setup(t, { PP_BACKUP_CHAT_ID: '-1005686311690', PP_BACKUP_HOUR_IST: '3' });
  await engine.tick();
  assert.equal(uploads.length, 1, 'first tick past 3 AM IST posts the backup');
  assert.equal(uploads[0].chatId, '-1005686311690');
  assert.equal(uploads[0].name, 'catalog-2026-12-07.json.gz');
  assert.equal(uploads[0].json.format, 'rojgar-bull-catalog', 'gzip carries the secret-free catalog JSON');
  await engine.tick();
  assert.equal(uploads.length, 1, 'same day: no repost');
  tick(24 * 3600 * 1000); // next day, 5:30 AM IST
  await engine.tick();
  assert.equal(uploads.length, 2, 'next day: new backup posted');
  assert.equal(uploads[1].name, 'catalog-2026-12-08.json.gz');
  assert.ok(calls.some((c) => c.method === 'deleteMessage' && c.args.message_id === 501), 'previous backup message deleted');
});

test('daily catalog backup: disabled without PP_BACKUP_CHAT_ID, and not before the IST hour', async (t) => {
  const a = await setup(t, {});
  await a.engine.tick();
  assert.equal(a.uploads.length, 0, 'no chat configured: nothing posted');
  const b = await setup(t, { PP_BACKUP_CHAT_ID: '-1005686311690', PP_BACKUP_HOUR_IST: '23' });
  await b.engine.tick();
  assert.equal(b.uploads.length, 0, 'before the configured IST hour: nothing posted');
});
