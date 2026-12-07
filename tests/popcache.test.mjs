import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, readdirSync } from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { DiskLru, pickDiskCap, pickDiskReserve } from '../ppspeed.ts';

const wait = (ms = 80) => new Promise((r) => setTimeout(r, ms));
const chunk = (n = 1024) => Buffer.alloc(n, 7);
async function fill(c, chat, msg, n) { for (let i = 0; i < n; i++) { await c.get(`c${chat}_${msg}_${i * 1024}`); c.put(`c${chat}_${msg}_${i * 1024}`, chunk()); } await wait(); }
const keysOf = (c, msg) => [...c.index.keys()].filter((k) => k.startsWith(`c1_${msg}_`)).length;

test('least played video is evicted first; most played stays; used never exceeds the limit', async (t) => {
  const dir = mkdtempSync(path.join(os.tmpdir(), 'pc-')); t.after(() => rmSync(dir, { recursive: true, force: true }));
  const c = new DiskLru(dir, 6 * 1024, 0); await wait();
  await fill(c, 1, 100, 3); await fill(c, 1, 200, 3);       // A=100, B=200 fill the cache exactly
  for (let i = 0; i < 5; i++) await c.get('c1_100_0');       // A played 5 more times
  await fill(c, 1, 300, 2);                                  // C arrives, cache is full
  assert.ok(c.bytes <= c.capBytes, 'under the limit');
  assert.equal(keysOf(c, 100), 3, 'popular video untouched');
  assert.equal(keysOf(c, 200), 1, 'least played video lost the chunks');
  assert.equal(keysOf(c, 300), 2, 'new video cached');
  const s = c.stats();
  assert.equal(s.policy, 'popularity'); assert.equal(s.usedMb, Math.round(c.bytes / 104857.6) / 10); assert.ok(s.limitMb >= 0);
  assert.equal(c.top(1)[0].video, 'c1_100');
});

test('a new video that nobody plays does not push out popular ones', async (t) => {
  const dir = mkdtempSync(path.join(os.tmpdir(), 'pc-')); t.after(() => rmSync(dir, { recursive: true, force: true }));
  const c = new DiskLru(dir, 4 * 1024, 0); await wait();
  await fill(c, 1, 100, 2); await fill(c, 1, 200, 2);
  for (let i = 0; i < 3; i++) { await c.get('c1_100_0'); await c.get('c1_200_0'); }
  c.put('c1_300_1024', chunk()); await wait(); // chunk of a video with zero plays (no start seen)
  assert.equal(keysOf(c, 100) + keysOf(c, 200), 4);
  assert.equal(keysOf(c, 300), 0);
});

test('popularity decays: an old favourite loses to what is played now', async (t) => {
  const dir = mkdtempSync(path.join(os.tmpdir(), 'pc-')); t.after(() => rmSync(dir, { recursive: true, force: true }));
  let now = 1_000_000; const c = new DiskLru(dir, 4 * 1024, 0); c.clock = () => now; await wait();
  await fill(c, 1, 100, 2);
  for (let i = 0; i < 6; i++) await c.get('c1_100_0');
  now += 30 * 24 * 3600_000; // a month later (half life 72 h)
  await fill(c, 1, 200, 2);
  await c.get('c1_200_0'); await c.get('c1_200_0');
  await fill(c, 1, 300, 2); await c.get('c1_300_0'); await c.get('c1_300_0'); await c.get('c1_300_0');
  c.put('c1_300_9999', chunk()); await wait();
  assert.equal(keysOf(c, 100), 0, 'stale favourite evicted');
  assert.ok(c.bytes <= c.capBytes);
});

test('index chunk follows its video; popularity survives a restart', async (t) => {
  const dir = mkdtempSync(path.join(os.tmpdir(), 'pc-')); t.after(() => rmSync(dir, { recursive: true, force: true }));
  assert.equal(DiskLru.video('x1_100'), 'c1_100'); assert.equal(DiskLru.video('c1_100_4096'), 'c1_100');
  const c = new DiskLru(dir, 1024 * 1024, 0); await wait();
  await fill(c, 1, 100, 2); for (let i = 0; i < 4; i++) await c.get('c1_100_0');
  c.savePlays(); await wait();
  assert.ok(readdirSync(dir).includes('plays.json'));
  const c2 = new DiskLru(dir, 1024 * 1024, 0); await wait(150);
  assert.equal(c2.index.size, 2, 'plays.json is not counted as cache');
  assert.ok(c2.top(1)[0].plays >= 4);
});

test('cap and reserve follow env and fit a 256 MB disk', () => {
  const old = { ...process.env };
  try {
    process.env.PP_DISK_CACHE_MB = '100'; delete process.env.PP_DISK_CACHE_GB; process.env.PP_DISK_RESERVE_MB = '20';
    const cap = pickDiskCap('/tmp'); assert.ok(cap <= 100 * 1024 ** 2 && cap >= 32 * 1024 ** 2);
    assert.equal(pickDiskReserve('/tmp'), 20 * 1024 ** 2);
    delete process.env.PP_DISK_RESERVE_MB; const r = pickDiskReserve('/tmp');
    assert.ok(r >= 64 * 1024 ** 2 && r <= 8 * 1024 ** 3);
  } finally { process.env = old; }
});
