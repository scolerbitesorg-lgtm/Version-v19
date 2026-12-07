import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { DiskLru } from '../ppspeed.ts';

const wait = (ms = 80) => new Promise((r) => setTimeout(r, ms));
const K = 1024;
const buf = Buffer.alloc(K, 1);

test('head chunks and pinned tail of every video survive eviction; middle chunks go first', async (t) => {
  const dir = mkdtempSync(path.join(os.tmpdir(), 'ht-')); t.after(() => rmSync(dir, { recursive: true, force: true }));
  const c = new DiskLru(dir, 40 * K, 0); await wait();
  c.headBytes = 3 * K; // head = chunks at offset 0,1K,2K
  // 4 videos x (3 head + 2 tail pinned + 5 middle) = 40 chunks = exactly the cap
  for (const m of [1, 2, 3, 4]) {
    for (let i = 0; i < 10; i++) {
      const tail = i >= 8;
      c.put(`c1_${m}_${i * K}`, buf, tail);
    }
    await wait(30);
  }
  // popular video 1 gets played a lot, then a new video arrives and needs room
  for (let i = 0; i < 9; i++) await c.get('c1_1_0');
  for (let i = 0; i < 6; i++) c.put(`c1_5_${i * K}`, buf, false);
  await wait(60);
  assert.ok(c.bytes <= c.capBytes, 'under the limit');
  for (const m of [1, 2, 3, 4]) {
    for (const i of [0, 1, 2, 8, 9]) assert.ok(c.has(`c1_${m}_${i * K}`), `video ${m} chunk ${i} (head/tail) kept`);
  }
  const middle = [...c.index.keys()].filter((k) => /_(3|4|5|6|7)\d{3}$/.test(k) && !k.startsWith('c1_5_')).length;
  assert.ok(middle < 20, 'middle chunks were the ones evicted');
});

test('if protected data alone exceeds the cap the cache still honours the limit', async (t) => {
  const dir = mkdtempSync(path.join(os.tmpdir(), 'ht-')); t.after(() => rmSync(dir, { recursive: true, force: true }));
  const c = new DiskLru(dir, 6 * K, 0); await wait();
  c.headBytes = 3 * K;
  for (const m of [1, 2, 3]) for (let i = 0; i < 3; i++) c.put(`c1_${m}_${i * K}`, buf, false);
  await wait(60);
  assert.ok(c.bytes <= c.capBytes);
});
