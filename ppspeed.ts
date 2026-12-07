// Speed + load hardening helpers (Nov 1 2026, task f17ddb47): disk LRU cache for media chunks,
// a gate (semaphore) for storage downloads, back-pressure aware writes, load shedding, box facts.
import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';

export function diskInfo(dir: string): { free: number; total: number } {
  try {
    const s: any = (fs as any).statfsSync(dir);
    return { free: Number(s.bavail) * Number(s.bsize), total: Number(s.blocks) * Number(s.bsize) };
  } catch {
    return { free: 0, total: 0 };
  }
}

/** Least-recently-used cache of small files on disk (one file per key). */
export class DiskLru {
  dir: string;
  capBytes: number;
  minFree: number;
  index = new Map<string, number>(); // key -> size (Map order = LRU order inside one video)
  bytes = 0;
  /** popularity: decayed play count per video. Evict the least popular video first (ties: least recently played). */
  plays = new Map<string, { n: number; t: number }>();
  vbytes = new Map<string, number>();
  halfLifeMs = (Number(process.env.PP_POP_HALFLIFE_H) > 0 ? Number(process.env.PP_POP_HALFLIFE_H) : 72) * 3600_000;
  clock: () => number = Date.now;
  private playsDirty = false;
  hits = 0;
  misses = 0;
  writes = 0;
  evictions = 0;
  writeErrors = 0;
  ready = false;
  private freeAt = 0;
  private freeVal = Infinity;
  private writing = new Set<string>();
  constructor(dir: string, capBytes: number, minFreeBytes: number) {
    this.dir = dir;
    this.capBytes = capBytes;
    this.minFree = minFreeBytes;
    try {
      fs.mkdirSync(dir, { recursive: true });
    } catch {}
    this.load().catch(() => {});
    const iv = setInterval(() => this.savePlays(), 60_000);
    (iv as any).unref?.();
  }
  /** key -> video id: chunks "c<chat>_<msg>_<offset>" and index "x<chat>_<msg>" belong to the same video "c<chat>_<msg>" */
  static video(key: string): string {
    const m = /^c(\d*_\d+)_\d+$/.exec(key) || /^x(\d*_\d+)$/.exec(key);
    return m ? 'c' + m[1] : key;
  }
  private score(v: string): number {
    const e = this.plays.get(v);
    if (!e) return 0;
    return e.n * Math.pow(0.5, Math.max(0, this.clock() - e.t) / this.halfLifeMs);
  }
  /** one play = the start of a video (first chunk requested) */
  bump(video: string) {
    const e = this.plays.get(video);
    const now = this.clock();
    this.plays.set(video, { n: (e ? this.score(video) : 0) + 1, t: now });
    this.playsDirty = true;
  }
  private addIdx(k: string, size: number) {
    this.index.set(k, size); this.bytes += size;
    const v = DiskLru.video(k); this.vbytes.set(v, (this.vbytes.get(v) || 0) + size);
  }
  private delIdx(k: string): number {
    const size = this.index.get(k);
    if (size === undefined) return 0;
    this.index.delete(k); this.bytes -= size;
    const v = DiskLru.video(k); const left = (this.vbytes.get(v) || 0) - size;
    if (left > 0) this.vbytes.set(v, left); else this.vbytes.delete(v);
    return size;
  }
  savePlays() {
    if (!this.playsDirty) return;
    this.playsDirty = false;
    for (const [v] of this.plays) if (!this.vbytes.has(v) && this.score(v) < 0.05) this.plays.delete(v);
    const obj: Record<string, [number, number]> = {};
    for (const [v, e] of this.plays) obj[v] = [Math.round(this.score(v) * 1000) / 1000, e.t];
    const f = path.join(this.dir, 'plays.json');
    fs.promises.writeFile(f + '.tmp', JSON.stringify(obj)).then(() => fs.promises.rename(f + '.tmp', f)).catch(() => {});
  }
  private file(key: string) {
    return path.join(this.dir, key.replace(/[^A-Za-z0-9_.-]/g, '_'));
  }
  private async load() {
    const names = await fs.promises.readdir(this.dir);
    const rows: Array<[string, number, number]> = [];
    try {
      const o = JSON.parse(await fs.promises.readFile(path.join(this.dir, 'plays.json'), 'utf8'));
      for (const [v, a] of Object.entries<any>(o)) if (Array.isArray(a)) this.plays.set(v, { n: Number(a[0]) || 0, t: Number(a[1]) || this.clock() });
    } catch {}
    for (const n of names) {
      if (n === 'plays.json') continue;
      if (n.endsWith('.tmp')) {
        fs.promises.unlink(path.join(this.dir, n)).catch(() => {});
        continue;
      }
      try {
        const st = await fs.promises.stat(path.join(this.dir, n));
        rows.push([n, st.size, st.mtimeMs]);
      } catch {}
    }
    rows.sort((a, b) => a[2] - b[2]);
    for (const [n, size] of rows) {
      if (!this.index.has(n)) this.addIdx(n, size);
    }
    this.ready = true;
    this.evict();
  }
  private free(): number {
    const now = Date.now();
    if (now - this.freeAt > 10_000) {
      this.freeAt = now;
      const d = diskInfo(this.dir);
      this.freeVal = d.total ? d.free : Infinity;
    }
    return this.freeVal;
  }
  has(key: string) {
    return this.index.has(key.replace(/[^A-Za-z0-9_.-]/g, '_'));
  }
  async get(key: string): Promise<Buffer | null> {
    const k = key.replace(/[^A-Za-z0-9_.-]/g, '_');
    if (/^c\d*_\d+_0$/.test(k)) this.bump(DiskLru.video(k)); // first chunk asked for = a play starts (hit or miss)
    const size = this.index.get(k);
    if (size === undefined) {
      this.misses++;
      return null;
    }
    try {
      const b = await fs.promises.readFile(this.file(k));
      this.index.delete(k);
      this.index.set(k, size);
      this.hits++;
      return b;
    } catch {
      this.delIdx(k);
      this.misses++;
      return null;
    }
  }
  put(key: string, buf: Buffer, pin = false) {
    const k = key.replace(/[^A-Za-z0-9_.-]/g, '_');
    if (pin) this.pinned.add(k);
    if (!buf || !buf.length || this.index.has(k) || this.writing.has(k)) return;
    if (this.free() < this.minFree + buf.length) {
      this.evict(true);
      if (this.free() < this.minFree + buf.length) return;
    }
    this.writing.add(k);
    const f = this.file(k);
    const tmp = f + '.' + process.pid + '.tmp';
    fs.promises
      .writeFile(tmp, buf)
      .then(() => fs.promises.rename(tmp, f))
      .then(() => {
        this.addIdx(k, buf.length);
        this.writes++;
        this.freeVal -= buf.length;
        this.evict();
      })
      .catch(() => {
        this.writeErrors++;
        fs.promises.unlink(tmp).catch(() => {});
      })
      .finally(() => this.writing.delete(k));
  }
  /** head chunks (first 6 MB, the moov + first frames) and tail chunks marked with pin() are the last to go */
  headBytes = Number(process.env.PP_HEAD_PROTECT_MB) > 0 ? Number(process.env.PP_HEAD_PROTECT_MB) * 1048576 : 6 * 1048576;
  pinned = new Set<string>();
  pin(key: string) { this.pinned.add(key.replace(/[^A-Za-z0-9_.-]/g, '_')); }
  isProtected(k: string): boolean {
    if (this.pinned.has(k)) return true;
    const m = /^c\d*_\d+_(\d+)$/.exec(k);
    return !!m && Number(m[1]) < this.headBytes;
  }
  evict(forFree = false) {
    const over = () => this.bytes > this.capBytes || (forFree && this.free() < this.minFree * 1.05);
    // pass 1: bulk of videos (least popular first), keeping every video's head + tail on disk, so a
    // cold start/seek-to-end on ANY listed video never goes back to Telegram for its index
    // pass 2 (only if still over the limit, e.g. protected data alone exceeds it): old behaviour
    for (const keepProtected of [true, false]) {
      let guard = 0;
      while (this.index.size && over() && guard++ < 5000) {
        let victim = '', vs = Infinity, vt = Infinity;
        for (const v of this.vbytes.keys()) {
          if (keepProtected) {
            let any = false;
            for (const k of this.index.keys()) { if (DiskLru.video(k) === v && !this.isProtected(k)) { any = true; break; } }
            if (!any) continue;
          }
          const s = this.score(v), t = this.plays.get(v)?.t || 0;
          if (s < vs || (s === vs && t < vt)) { victim = v; vs = s; vt = t; }
        }
        if (!victim) break;
        let removed = 0;
        for (const k of [...this.index.keys()]) {
          if (DiskLru.video(k) !== victim) continue;
          if (keepProtected && this.isProtected(k)) continue;
          const size = this.delIdx(k);
          this.pinned.delete(k);
          removed++;
          this.evictions++;
          this.freeVal += size;
          fs.promises.unlink(this.file(k)).catch(() => {});
          if (!over()) break;
        }
        if (!removed) break;
      }
      if (!over()) break;
    }
  }
  dropPrefix(prefix: string): number {
    let n = 0;
    for (const k of [...this.index.keys()]) {
      if (!k.startsWith(prefix)) continue;
      this.delIdx(k);
      fs.promises.unlink(this.file(k)).catch(() => {});
      n++;
    }
    return n;
  }
  stats() {
    return { ready: this.ready, files: this.index.size, mb: Math.round(this.bytes / 1048576), capMb: Math.round(this.capBytes / 1048576), hits: this.hits, misses: this.misses, writes: this.writes, evictions: this.evictions, writeErrors: this.writeErrors,
      usedMb: Math.round(this.bytes / 104857.6) / 10, limitMb: Math.round(this.capBytes / 104857.6) / 10, videos: this.vbytes.size, policy: 'popularity', halfLifeH: Math.round(this.halfLifeMs / 360000) / 10 };
  }
  /** most popular cached videos first: {video, plays (decayed), mb} */
  top(n = 20) {
    return [...this.vbytes.entries()].map(([v, b]) => ({ video: v, plays: Math.round(this.score(v) * 100) / 100, mb: Math.round(b / 104857.6) / 10 }))
      .sort((a, b) => b.plays - a.plays || b.mb - a.mb).slice(0, n);
  }
}

/** Counting semaphore with a queue, wait timeout and a low-priority lane (background warm-ups). */
export class Gate {
  max: number;
  active = 0;
  q: Array<{ res: (ok: boolean) => void; low: boolean; t: any }> = [];
  timeouts = 0;
  peakQueue = 0;
  constructor(max: number) {
    this.max = max;
  }
  acquire(timeoutMs: number, low = false): Promise<boolean> {
    const limit = low ? Math.max(1, Math.floor(this.max / 2)) : this.max;
    if (this.active < limit && (low ? this.q.length === 0 : true)) {
      this.active++;
      return Promise.resolve(true);
    }
    return new Promise((res) => {
      const item: any = { res, low, t: null };
      item.t = setTimeout(() => {
        const i = this.q.indexOf(item);
        if (i >= 0) this.q.splice(i, 1);
        this.timeouts++;
        res(false);
      }, timeoutMs);
      if (low) this.q.push(item);
      else {
        // player requests jump ahead of background warm-ups
        const i = this.q.findIndex((x) => x.low);
        if (i < 0) this.q.push(item);
        else this.q.splice(i, 0, item);
      }
      this.peakQueue = Math.max(this.peakQueue, this.q.length);
    });
  }
  release() {
    this.active = Math.max(0, this.active - 1);
    const lowLimit = Math.max(1, Math.floor(this.max / 2));
    for (let i = 0; i < this.q.length; i++) {
      const it = this.q[i];
      if (this.active < (it.low ? lowLimit : this.max)) {
        this.q.splice(i, 1);
        clearTimeout(it.t);
        this.active++;
        it.res(true);
        return;
      }
      if (!it.low) return;
    }
  }
  stats() {
    return { max: this.max, active: this.active, queued: this.q.length, peakQueue: this.peakQueue, timeouts: this.timeouts };
  }
}

/** res.write that waits for the socket to drain (slow phones never pile bytes up in our memory). */
export function writeDrain(res: any, buf: Buffer, timeoutMs = 45_000): Promise<boolean> {
  if (!res || res.destroyed || res.writableEnded) return Promise.resolve(false);
  if (res.write(buf)) return Promise.resolve(true);
  return new Promise((resolve) => {
    let done = false;
    const fin = (ok: boolean) => {
      if (done) return;
      done = true;
      clearTimeout(t);
      res.off('drain', onDrain);
      res.off('close', onClose);
      resolve(ok);
    };
    const onDrain = () => fin(true);
    const onClose = () => fin(false);
    const t = setTimeout(() => {
      fin(false);
      try {
        res.destroy();
      } catch {}
    }, timeoutMs);
    res.once('drain', onDrain);
    res.once('close', onClose);
  });
}

// ---------- load facts + shedding ----------
/** Container memory limit in bytes (cgroup v2 memory.max, else v1), or 0 when there is none / unreadable. */
export function cgroupMemLimit(read: (f: string) => string = (f) => fs.readFileSync(f, 'utf8'), host = os.totalmem()): number {
  for (const f of ['/sys/fs/cgroup/memory.max', '/sys/fs/cgroup/memory/memory.limit_in_bytes']) {
    try {
      const s = read(f).trim();
      if (!s || s === 'max') continue;
      const n = Number(s);
      if (Number.isFinite(n) && n > 0 && n < host) return n; // v1 "no limit" is a huge number >= host RAM
    } catch { /* not there */ }
  }
  return 0;
}
export function cgroupMemUsed(read: (f: string) => string = (f) => fs.readFileSync(f, 'utf8')): number {
  for (const f of ['/sys/fs/cgroup/memory.current', '/sys/fs/cgroup/memory/memory.usage_in_bytes']) {
    try { const n = Number(read(f).trim()); if (Number.isFinite(n) && n > 0) return n; } catch { /* none */ }
  }
  return 0;
}
export function shedLimitMb(totalBytes: number): number { return Math.round(Math.min(totalBytes * 0.7, 6 * 1024 ** 3) / 1048576); }
const CG_LIMIT = cgroupMemLimit();
// the real ceiling is the container limit when there is one, not the host RAM
const TOTAL_MEM = CG_LIMIT || os.totalmem();
export function effectiveMemBytes() { return TOTAL_MEM; }
export const LOAD = {
  streamsActive: 0,
  streamsPeak: 0,
  lagMs: 0,
  lagMax: 0,
  shed: { streams: 0, memory: 0, lag: 0 } as Record<string, number>,
  maxStreams: Number(process.env.PP_MAX_STREAMS) || 2500,
  rssShedMb: Number(process.env.PP_RSS_SHED_MB) || shedLimitMb(TOTAL_MEM),
  served: 0,
  bytesOut: 0,
};
let lagLast = Date.now();
setInterval(() => {
  const now = Date.now();
  const lag = Math.max(0, now - lagLast - 250);
  lagLast = now;
  LOAD.lagMs = Math.round(LOAD.lagMs * 0.7 + lag * 0.3);
  LOAD.lagMax = Math.max(LOAD.lagMax, lag);
}, 250).unref?.();

export const BUSY_MSG = 'Server busy hai — 10 sec me dobara try karein';
/** null = fine; otherwise the reason a NEW stream / session should wait. */
export function overloaded(kind: 'stream' | 'api'): string | null {
  const rssMb = process.memoryUsage().rss / 1048576;
  if (kind === 'stream') {
    if (LOAD.streamsActive >= LOAD.maxStreams) return 'streams';
    if (rssMb > LOAD.rssShedMb) return 'memory';
    if (LOAD.lagMs > 500) return 'lag';
  } else {
    if (rssMb > LOAD.rssShedMb * 1.15) return 'memory';
    if (LOAD.lagMs > 2000) return 'lag';
  }
  return null;
}
export function sendBusy(res: any, why: string) {
  LOAD.shed[why] = (LOAD.shed[why] || 0) + 1;
  if (res.headersSent) {
    try {
      res.destroy();
    } catch {}
    return;
  }
  res.setHeader('Retry-After', '10');
  res.setHeader('Cache-Control', 'no-store');
  res.status(503).json({ ok: false, busy: true, error: BUSY_MSG });
}
/** Counts an open stream response until it closes. */
export function trackStream(res: any) {
  LOAD.streamsActive++;
  LOAD.served++;
  LOAD.streamsPeak = Math.max(LOAD.streamsPeak, LOAD.streamsActive);
  let done = false;
  const fin = () => {
    if (done) return;
    done = true;
    LOAD.streamsActive--;
    try {
      LOAD.bytesOut += Number(res.socket?.bytesWritten ? 0 : 0);
    } catch {}
  };
  res.on('finish', fin);
  res.on('close', fin);
}

export function boxFacts(dataDir: string) {
  const d = diskInfo(dataDir);
  let nofile = '';
  try {
    const lim = fs.readFileSync('/proc/self/limits', 'utf8').split('\n').find((l) => l.startsWith('Max open files'));
    nofile = lim ? lim.replace(/\s+/g, ' ').trim() : '';
  } catch {}
  const mu = process.memoryUsage();
  return {
    cpus: os.cpus().length,
    memTotalMb: Math.round(TOTAL_MEM / 1048576),
    memLimitMb: CG_LIMIT ? Math.round(CG_LIMIT / 1048576) : null,
    memFreeMb: CG_LIMIT ? Math.max(0, Math.round((CG_LIMIT - (cgroupMemUsed() || process.memoryUsage().rss)) / 1048576)) : Math.round(os.freemem() / 1048576),
    load: os.loadavg().map((x) => Math.round(x * 100) / 100),
    diskFreeGb: Math.round((d.free / 1024 ** 3) * 10) / 10,
    diskTotalGb: Math.round((d.total / 1024 ** 3) * 10) / 10,
    rssMb: Math.round(mu.rss / 1048576),
    heapMb: Math.round(mu.heapUsed / 1048576),
    extMb: Math.round((mu.external + (mu as any).arrayBuffers) / 1048576),
    nofile,
    node: process.version,
    streamsActive: LOAD.streamsActive,
    streamsPeak: LOAD.streamsPeak,
    streamsServed: LOAD.served,
    maxStreams: LOAD.maxStreams,
    rssShedMb: LOAD.rssShedMb,
    lagMs: LOAD.lagMs,
    lagMax: LOAD.lagMax,
    shed: LOAD.shed,
  };
}

/** Space that must stay free on the disk. PP_DISK_RESERVE_MB, else 10% of the disk (64 MB to 8 GB). */
export function pickDiskReserve(dir: string): number {
  const env = Number(process.env.PP_DISK_RESERVE_MB);
  if (env >= 0 && process.env.PP_DISK_RESERVE_MB !== undefined && process.env.PP_DISK_RESERVE_MB !== '') return env * 1024 ** 2;
  const d = diskInfo(dir);
  if (!d.total) return 8 * 1024 ** 3;
  return Math.min(8 * 1024 ** 3, Math.max(64 * 1024 ** 2, d.total * 0.1));
}
/** Disk cache size limit: PP_DISK_CACHE_MB (or PP_DISK_CACHE_GB), else 12 GB; never more than (disk free + already cached) minus the reserve. */
export function pickDiskCap(dir: string, cachedBytes = 0): number {
  const mb = Number(process.env.PP_DISK_CACHE_MB), gb = Number(process.env.PP_DISK_CACHE_GB);
  const d = diskInfo(dir);
  const want = (mb > 0 ? mb * 1024 ** 2 : (gb > 0 ? gb : 12) * 1024 ** 3);
  if (!d.total) return Math.min(want, 2 * 1024 ** 3);
  const room = d.free + cachedBytes - pickDiskReserve(dir);
  return Math.max(Math.min(32 * 1024 ** 2, want), Math.min(want, room));
}
