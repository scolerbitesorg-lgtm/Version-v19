// ===== Rojgar Bull ANALYTICS + MULTI-ADMIN + MAGIC LINK (Nov 1 2026, task aedea3d7) =====
// Storage: DATA_DIR/ppan.sqlite (WAL, on disk). pp2.sqlite is ATTACHed read-only-by-use as "c" for titles/paths.
// Users are anonymous: the browser holds a random secret uid; the admin sees only the sequential PP-000123 number.
import { DatabaseSync } from 'node:sqlite';
import crypto from 'node:crypto';
import fs from 'node:fs';

export interface PPANDeps {
  app: any;
  dataPath: (f: string) => string;
  setupKeyOk: (req: any) => boolean;
  clientIp: (req: any) => string;
  legacyHash: () => string; // the old single ADMIN_PASSWORD_HASH → becomes the Owner account once
  sessionSecret: () => string;
  legacyVerify: (tok: string) => boolean; // old v1 tokens (issued before this build) = Owner
  originOk: (req: any) => boolean;
  sendTg: (chatId: string, text: string) => Promise<boolean>;
  health: () => any;
  adminUrl: string;
  liveStreams: () => number;
  adminSso?: (req: any) => { allow: boolean; domain?: string; secure?: boolean } | null; // hub-v16 SSO: password login सिर्फ़ MAIN admin host पर; success पर pp_admin cookie
  // hub-v19: admin auth material (hash/tv/disabled/role/name/email) rides the cluster snapshot via pp2 kv 'admKeys',
  // so EVERY node verifies the same tokens. Present = authoritative; absent/empty = node-local rows (standalone).
  admKeys?: () => Record<string, { h: string; tv: number; d: number; n?: string; e?: string; r?: string; u?: number }> | null;
  admKeyPush?: (id: number, rec: { h: string; tv: number; d: number; n: string; e: string; r: string } | null) => void; // null = admin deleted; server wires it leader-only
}

let D: PPANDeps;
let db: any;
const now = () => Date.now();
const stc = new Map<string, any>();
function S(sql: string) {
  let s = stc.get(sql);
  if (!s) { s = db.prepare(sql); stc.set(sql, s); }
  return s;
}
const IST_MS = 330 * 60 * 1000;
const dayOf = (t: number) => new Date(t + IST_MS).toISOString().slice(0, 10); // IST calendar day
const ppid = (n: number) => 'PP-' + String(n).padStart(6, '0');
const numOf = (s: any) => {
  const m = String(s || '').trim().toUpperCase().match(/^(?:PP-?)?0*(\d{1,9})$/);
  return m ? Number(m[1]) : 0;
};
function kvGet(k: string, d: any = null) {
  const r = S('SELECT v FROM kv WHERE k=?').get(k);
  if (!r) return d;
  try { return JSON.parse(r.v); } catch { return d; }
}
function kvSet(k: string, v: any) { S('INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v').run(k, JSON.stringify(v)); }

function openDb() {
  db = new DatabaseSync(D.dataPath('ppan.sqlite'));
  db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=4000; PRAGMA cache_size=-4000; PRAGMA temp_store=MEMORY;`);
  db.exec(`
  CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT);
  CREATE TABLE IF NOT EXISTS users(
    num INTEGER PRIMARY KEY AUTOINCREMENT, uid TEXT UNIQUE NOT NULL, first INTEGER NOT NULL, last INTEGER NOT NULL,
    visits INTEGER NOT NULL DEFAULT 1, dev TEXT, os TEXT, br TEXT, city TEXT, region TEXT, country TEXT,
    watch INTEGER NOT NULL DEFAULT 0, vids INTEGER NOT NULL DEFAULT 0, plays INTEGER NOT NULL DEFAULT 0,
    blocked INTEGER NOT NULL DEFAULT 0, note TEXT, lastv TEXT, lastw INTEGER);
  CREATE INDEX IF NOT EXISTS users_last ON users(last);
  CREATE INDEX IF NOT EXISTS users_watch ON users(watch);
  CREATE INDEX IF NOT EXISTS users_first ON users(first);
  CREATE TABLE IF NOT EXISTS uv(num INTEGER NOT NULL, item TEXT NOT NULL, sec INTEGER NOT NULL DEFAULT 0, pos REAL, maxpos REAL, dur REAL,
    first INTEGER, last INTEGER, plays INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(num,item)) WITHOUT ROWID;
  CREATE INDEX IF NOT EXISTS uv_item ON uv(item, sec);
  CREATE TABLE IF NOT EXISTS dau(day TEXT NOT NULL, num INTEGER NOT NULL, sec INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(day,num)) WITHOUT ROWID;
  CREATE TABLE IF NOT EXISTS dsite(day TEXT PRIMARY KEY, nu INTEGER NOT NULL DEFAULT 0, visits INTEGER NOT NULL DEFAULT 0, watch INTEGER NOT NULL DEFAULT 0, plays INTEGER NOT NULL DEFAULT 0);
  CREATE TABLE IF NOT EXISTS ditem(day TEXT NOT NULL, item TEXT NOT NULL, sec INTEGER NOT NULL DEFAULT 0, plays INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(day,item)) WITHOUT ROWID;
  CREATE TABLE IF NOT EXISTS admins(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, email TEXT, role TEXT NOT NULL, hash TEXT NOT NULL,
    tg TEXT, created INTEGER, by TEXT, disabled INTEGER NOT NULL DEFAULT 0, last_login INTEGER, tv INTEGER NOT NULL DEFAULT 1);
  CREATE TABLE IF NOT EXISTS alog(id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL, aid INTEGER, name TEXT, kind TEXT, ok INTEGER, ip TEXT, dev TEXT, city TEXT, what TEXT);
  CREATE INDEX IF NOT EXISTS alog_kind ON alog(kind, id);
  CREATE TABLE IF NOT EXISTS magic(h TEXT PRIMARY KEY, aid INTEGER NOT NULL, exp INTEGER NOT NULL, used INTEGER NOT NULL DEFAULT 0, ts INTEGER, via TEXT);
  CREATE TABLE IF NOT EXISTS mailq(id INTEGER PRIMARY KEY AUTOINCREMENT, aid INTEGER NOT NULL, email TEXT NOT NULL, ts INTEGER NOT NULL, state TEXT NOT NULL DEFAULT 'q', tries INTEGER NOT NULL DEFAULT 0, sent INTEGER, info TEXT);
  CREATE TABLE IF NOT EXISTS mreq(k TEXT NOT NULL, ts INTEGER NOT NULL);
  CREATE INDEX IF NOT EXISTS mreq_k ON mreq(k, ts);
  `);
  try { db.exec(`ATTACH DATABASE '${D.dataPath('pp2.sqlite').replace(/'/g, "''")}' AS c`); } catch (e) { console.error('[ppan] attach', e); }
  // Owner account from the existing shared password (it keeps working). FIRST BOOT ONLY:
  // hub-v18.1 rule — panel se badla hua password (DB row) hamesha maany hai; env/secrets ka
  // ADMIN_PASSWORD_HASH sirf pehli baar seed karta hai, baad me kabhi DB rotation ko override nahi karta.
  if (!S('SELECT count(*) c FROM admins').get().c) {
    const h = D.legacyHash();
    if (h) { S('INSERT INTO admins(id,name,email,role,hash,tg,created,by) VALUES(1,?,?,?,?,?,?,?)').run('Owner', '', 'owner', h, String(process.env.TELEGRAM_OWNER_ID || ''), now(), 'migration'); pushKey(1); }
  } else {
    try {
      const r1 = adminRow(1);
      if (r1 && D.legacyHash() && r1.hash !== D.legacyHash()) console.warn('[ppan] note: env ADMIN_PASSWORD_HASH aur Owner ka panel-password alag hain — DB (panel rotation) hi maany hai; env kabhi DB rotation ko override nahi karta.');
    } catch { /* ignore */ }
  }
}

// ---------- device / place ----------
function parseUa(ua: string) {
  ua = String(ua || '');
  let os = 'Other', dev = 'desktop';
  if (/Android/i.test(ua)) { os = 'Android'; dev = /Mobile/i.test(ua) ? 'phone' : 'tablet'; }
  else if (/iPhone|iPod/i.test(ua)) { os = 'iPhone'; dev = 'phone'; }
  else if (/iPad/i.test(ua) || (/Macintosh/i.test(ua) && /Mobile/i.test(ua))) { os = 'iPad'; dev = 'tablet'; }
  else if (/Windows/i.test(ua)) os = 'Windows';
  else if (/Mac OS X|Macintosh/i.test(ua)) os = 'Mac';
  else if (/CrOS/i.test(ua)) os = 'ChromeOS';
  else if (/Linux/i.test(ua)) os = 'Linux';
  let br = 'Other';
  if (/SamsungBrowser/i.test(ua)) br = 'Samsung';
  else if (/MiuiBrowser|XiaoMi/i.test(ua)) br = 'Mi Browser';
  else if (/OPR\/|Opera/i.test(ua)) br = 'Opera';
  else if (/Edg\//i.test(ua)) br = 'Edge';
  else if (/UCBrowser/i.test(ua)) br = 'UC';
  else if (/FBAN|FBAV|Instagram/i.test(ua)) br = 'FB/Insta app';
  else if (/Telegram/i.test(ua)) br = 'In-app';
  else if (/; wv\)/i.test(ua)) br = 'App WebView';
  else if (/Firefox|FxiOS/i.test(ua)) br = 'Firefox';
  else if (/CriOS|Chrome/i.test(ua)) br = 'Chrome';
  else if (/Safari/i.test(ua)) br = 'Safari';
  if (/bot|crawl|spider|headless|lighthouse/i.test(ua)) dev = 'bot';
  return { os, dev, br };
}
function place(req: any) {
  const h = req.headers || {};
  const dec = (v: any) => { try { return v ? decodeURIComponent(String(v)).slice(0, 60) : ''; } catch { return String(v || '').slice(0, 60); } };
  return { city: dec(h['cf-ipcity']), region: dec(h['cf-region']), country: String(h['cf-ipcountry'] || '').slice(0, 4) };
}
const devLabel = (r: any) => `${r.os || ''}${r.br ? ' • ' + r.br : ''}`;

// ---------- live presence (memory, bounded) ----------
const live = new Map<number, { t: number; item: string; play: number }>();
function touchLive(num: number, item = '', playing = false) {
  const o = live.get(num) || { t: 0, item: '', play: 0 };
  o.t = now();
  if (item) o.item = item;
  if (playing) o.play = now();
  live.set(num, o);
  if (live.size > 50000) { const cut = now() - 5 * 60_000; for (const [k, v] of live) if (v.t < cut) live.delete(k); }
}
setInterval(() => { const cut = now() - 6 * 60_000; for (const [k, v] of live) if (v.t < cut) live.delete(k); }, 60_000).unref?.();

// ---------- uid cache ----------
const uidCache = new Map<string, { num: number; blocked: number; last: number }>();
function userByUid(uid: string) {
  const c = uidCache.get(uid);
  if (c) return c;
  const r = S('SELECT num, blocked, last FROM users WHERE uid=?').get(uid);
  if (!r) return null;
  const v = { num: Number(r.num), blocked: Number(r.blocked), last: Number(r.last) };
  if (uidCache.size > 20000) uidCache.clear();
  uidCache.set(uid, v);
  return v;
}
const itemOk = new Map<string, number>();
function itemExists(id: string): boolean {
  if (!/^[A-Za-z0-9_-]{4,40}$/.test(id)) return false;
  const c = itemOk.get(id);
  if (c !== undefined) return c > 0;
  let ok = 0;
  try { ok = S('SELECT 1 x FROM c.items WHERE id=?').get(id) ? 1 : 0; } catch { ok = 0; }
  if (itemOk.size > 20000) itemOk.clear();
  itemOk.set(id, ok);
  return ok > 0;
}

// ---------- write buffer (flushed every 10 s in one transaction) ----------
type Beat = { num: number; item: string; s: number; p: number; d: number; n: number; t: number };
let beats: Beat[] = [];
const touches = new Map<number, number>();
const lastBeat = new Map<string, number>();
function flush() {
  if (!beats.length && !touches.size) return;
  const b = beats; beats = [];
  const tz = new Map(touches); touches.clear();
  try {
    db.exec('BEGIN');
    for (const [num, t] of tz) S('UPDATE users SET last=max(last,?) WHERE num=?').run(t, num);
    for (const x of b) {
      const day = dayOf(x.t);
      const prev = S('SELECT sec FROM uv WHERE num=? AND item=?').get(x.num, x.item);
      if (!prev) {
        S('INSERT INTO uv(num,item,sec,pos,maxpos,dur,first,last,plays) VALUES(?,?,?,?,?,?,?,?,?)').run(x.num, x.item, x.s, x.p, x.p, x.d, x.t, x.t, x.n ? 1 : 0);
        S('UPDATE users SET vids=vids+1 WHERE num=?').run(x.num);
      } else {
        S('UPDATE uv SET sec=sec+?, pos=?, maxpos=max(coalesce(maxpos,0),?), dur=CASE WHEN ?>0 THEN ? ELSE dur END, last=?, plays=plays+? WHERE num=? AND item=?')
          .run(x.s, x.p, x.p, x.d, x.d, x.t, x.n ? 1 : 0, x.num, x.item);
      }
      S('UPDATE users SET watch=watch+?, plays=plays+?, lastv=?, lastw=?, last=max(last,?) WHERE num=?').run(x.s, x.n ? 1 : 0, x.item, x.t, x.t, x.num);
      S('INSERT INTO dau(day,num,sec) VALUES(?,?,?) ON CONFLICT(day,num) DO UPDATE SET sec=sec+excluded.sec').run(day, x.num, x.s);
      S('INSERT INTO ditem(day,item,sec,plays) VALUES(?,?,?,?) ON CONFLICT(day,item) DO UPDATE SET sec=sec+excluded.sec, plays=plays+excluded.plays').run(day, x.item, x.s, x.n ? 1 : 0);
      S('INSERT INTO dsite(day,watch,plays) VALUES(?,?,?) ON CONFLICT(day) DO UPDATE SET watch=watch+excluded.watch, plays=plays+excluded.plays').run(day, x.s, x.n ? 1 : 0);
    }
    db.exec('COMMIT');
  } catch (e) {
    try { db.exec('ROLLBACK'); } catch {}
    console.error('[ppan] flush', e);
  }
}
function prune() {
  try {
    const d90 = dayOf(now() - 90 * 86400_000), d400 = dayOf(now() - 400 * 86400_000);
    S('DELETE FROM dau WHERE day < ?').run(d90);
    S('DELETE FROM ditem WHERE day < ?').run(d400);
    S('DELETE FROM dsite WHERE day < ?').run(d400);
    S('DELETE FROM alog WHERE id < (SELECT max(id)-20000 FROM alog)').run();
    S('DELETE FROM magic WHERE exp < ?').run(now() - 86400_000);
    S('DELETE FROM mailq WHERE ts < ?').run(now() - 30 * 86400_000);
    S('DELETE FROM mreq WHERE ts < ?').run(now() - 2 * 3600_000);
    for (const [k, t] of lastBeat) if (now() - t > 3600_000) lastBeat.delete(k);
  } catch (e) { console.error('[ppan] prune', e); }
}

// ---------- errors counter (for the health card) ----------
const errHours = new Map<number, number>();
let watchHook: ((uid: string, sec: number) => void) | null = null;
export function ppanOnWatch(f: (uid: string, sec: number) => void) { watchHook = f; }
export function ppanCountError() {
  const h = Math.floor(now() / 3600_000);
  errHours.set(h, (errHours.get(h) || 0) + 1);
  if (errHours.size > 30) for (const k of errHours.keys()) if (k < h - 26) errHours.delete(k);
}
function errors24h() { const h = Math.floor(now() / 3600_000); let n = 0; for (const [k, v] of errHours) if (k > h - 24) n += v; return n; }

// ---------- text body ----------
function bodyOf(req: any): any {
  if (req.body && typeof req.body === 'object' && !Buffer.isBuffer(req.body)) return req.body;
  try { return JSON.parse(String(req.body || '{}')); } catch { return {}; }
}
const newUserIp = new Map<string, { t0: number; n: number }>();

// ---------- public tracking API ----------
function registerPublic(app: any, express: any) {
  const txt = express.text({ type: () => true, limit: '4kb' });
  app.post('/api/v2/u/hello', txt, (req: any, res: any) => {
    res.setHeader('Cache-Control', 'no-store');
    try {
      const b = bodyOf(req);
      const t = now();
      const ua = String(req.headers['user-agent'] || '');
      const u0 = String(b.u || '');
      let row = /^[A-Za-z0-9_-]{20,40}$/.test(u0) ? userByUid(u0) : null;
      const pl = place(req);
      if (row) {
        const newVisit = t - row.last > 30 * 60_000;
        if (newVisit) {
          const pu = parseUa(ua);
          S('UPDATE users SET last=?, visits=visits+1, dev=?, os=?, br=?, city=coalesce(nullif(?,\'\'),city), region=coalesce(nullif(?,\'\'),region), country=coalesce(nullif(?,\'\'),country) WHERE num=?')
            .run(t, pu.dev, pu.os, pu.br, pl.city, pl.region, pl.country, row.num);
          S("INSERT INTO dsite(day,visits) VALUES(?,1) ON CONFLICT(day) DO UPDATE SET visits=visits+1").run(dayOf(t));
          S('INSERT INTO dau(day,num,sec) VALUES(?,?,0) ON CONFLICT(day,num) DO NOTHING').run(dayOf(t), row.num);
        } else touches.set(row.num, t);
        row.last = t;
        touchLive(row.num);
        return res.json({ ok: true, u: u0, id: ppid(row.num), b: row.blocked ? 1 : 0, m: row.blocked ? blockMsg() : undefined });
      }
      // new device → new number (per-IP cap so a script can't flood the table)
      const ip = D.clientIp(req);
      let w = newUserIp.get(ip);
      if (!w || t - w.t0 > 3600_000) { w = { t0: t, n: 0 }; newUserIp.set(ip, w); }
      if (newUserIp.size > 50000) newUserIp.clear();
      if (++w.n > Number(process.env.PP_NEWUSER_PER_IP_H || 200)) return res.json({ ok: false });
      const pu = parseUa(ua);
      if (pu.dev === 'bot') return res.json({ ok: false });
      const uid = crypto.randomBytes(18).toString('base64url');
      const r = S('INSERT INTO users(uid,first,last,visits,dev,os,br,city,region,country) VALUES(?,?,?,1,?,?,?,?,?,?)')
        .run(uid, t, t, pu.dev, pu.os, pu.br, pl.city, pl.region, pl.country);
      const num = Number(r.lastInsertRowid);
      S("INSERT INTO dsite(day,nu,visits) VALUES(?,1,1) ON CONFLICT(day) DO UPDATE SET nu=nu+1, visits=visits+1").run(dayOf(t));
      S('INSERT INTO dau(day,num,sec) VALUES(?,?,0) ON CONFLICT(day,num) DO NOTHING').run(dayOf(t), num);
      uidCache.set(uid, { num, blocked: 0, last: t });
      touchLive(num);
      res.json({ ok: true, u: uid, id: ppid(num), b: 0 });
    } catch (e) {
      console.error('[ppan] hello', e);
      res.json({ ok: false });
    }
  });
  app.post('/api/v2/u/hb', txt, (req: any, res: any) => {
    res.setHeader('Cache-Control', 'no-store');
    try {
      const b = bodyOf(req);
      const list = Array.isArray(b.l) ? b.l.slice(0, 5) : [b];
      const row = userByUid(String(b.u || ''));
      if (!row) return res.json({ ok: false, r: 1 }); // r=1 → client says hello again
      if (row.blocked) return res.json({ ok: true, b: 1, m: blockMsg() });
      const t = now();
      for (const x of list) {
        const item = String(x.i || '');
        if (!itemExists(item)) continue;
        const key = row.num + '|' + item;
        const lb = lastBeat.get(key) || 0;
        let s = Math.max(0, Math.min(Number(x.s) || 0, 120));
        // never more watch-time than wall-clock time since this user's last beat on this video (+10 s slack)
        if (lb) s = Math.min(s, Math.max(0, (t - lb) / 1000 + 10));
        s = Math.round(s);
        lastBeat.set(key, t);
        if (s > 0 && watchHook) { try { watchHook(String(b.u || ''), s); } catch {} }
        const p = Math.max(0, Math.min(Number(x.p) || 0, 86400 * 2));
        const d = Math.max(0, Math.min(Number(x.d) || 0, 86400 * 2));
        if (s <= 0 && !x.n) { touchLive(row.num, item, true); continue; }
        if (beats.length < 20000) beats.push({ num: row.num, item, s, p, d, n: x.n ? 1 : 0, t });
        touchLive(row.num, item, !x.x);
      }
      touches.set(row.num, t);
      res.json({ ok: true });
    } catch (e) {
      res.json({ ok: false });
    }
  });
}
function blockMsg() {
  return String(kvGet('blockMsg', '') || '🙏 माफ़ कीजिए, आपका एक्सेस अभी बंद है। किसी सवाल के लिए एडमिन से संपर्क करें।');
}

// ---------- admin auth (multi-admin) ----------
function scryptHashAsync(pw: string): Promise<string> {
  const salt = crypto.randomBytes(16);
  return new Promise((ok, no) => crypto.scrypt(pw, salt, 32, { N: 16384, r: 8, p: 1, maxmem: 64 * 1024 * 1024 }, (e, h) => e ? no(e) : ok(`scrypt$16384$8$1$${salt.toString('base64')}$${h.toString('base64')}`)));
}
function scryptCheckAsync(pw: string, stored: string): Promise<boolean> {
  const parts = String(stored || '').split('$');
  if (parts.length !== 6 || parts[0] !== 'scrypt' || !pw) return Promise.resolve(false);
  return new Promise((ok) => crypto.scrypt(pw, Buffer.from(parts[4], 'base64'), 32, { N: Number(parts[1]), r: Number(parts[2]), p: Number(parts[3]), maxmem: 64 * 1024 * 1024 }, (e, got) => {
    if (e) return ok(false);
    const want = Buffer.from(parts[5], 'base64');
    ok(want.length === got.length && crypto.timingSafeEqual(want, got));
  }));
}
const TTL = 8 * 3600_000;
function keyFor(a: any) { return crypto.createHash('sha256').update(D.sessionSecret() + '|v2|' + a.hash + '|' + a.tv).digest(); }
function issue(a: any) {
  const exp = now() + TTL;
  const body = `v2.${a.id}.${exp}.${crypto.randomBytes(9).toString('base64url')}`;
  return { token: `${body}.${crypto.createHmac('sha256', keyFor(a)).update(body).digest('base64url')}`, exp };
}
function adminRow(id: number) { return S('SELECT * FROM admins WHERE id=?').get(id); }
// hub-v19: replicated map wins over the node-local row (a stale replica still verifies the leader's rotations)
function authMaterial(id: number): any {
  const K = D.admKeys ? D.admKeys() : null;
  const k = K && K[String(id)];
  if (k && k.h) return { id, name: String(k.n || ''), email: String(k.e || ''), role: String(k.r || 'owner'), hash: String(k.h), tv: Number(k.tv) || 1, disabled: Number(k.d) || 0 };
  return adminRow(id);
}
function pushKey(id: number) {
  if (!D.admKeyPush) return;
  try {
    const a = adminRow(id);
    D.admKeyPush(id, a ? { h: String(a.hash), tv: Number(a.tv) || 1, d: a.disabled ? 1 : 0, n: String(a.name || ''), e: String(a.email || ''), r: String(a.role || 'owner') } : null);
  } catch (e) { console.error('[ppan] admKeyPush', e); }
}
// hub-v19.1: reconcile the replicated map with the local admins table. On the leader the local table is the
// truth (every admin write proxies there): publish missing or changed entries, drop entries for deleted admins.
// Safe to call any time — the server wiring makes admKeyPush a no-op on non-leaders.
export function ppanAdmKeysSync(): void {
  try {
    if (!D.admKeyPush) return;
    const K: any = (D.admKeys ? D.admKeys() : null) || {};
    const local = S('SELECT * FROM admins').all();
    const seen = new Set<string>();
    for (const a of local) {
      seen.add(String(a.id));
      const k = K[String(a.id)];
      if (!k || String(k.h || '') !== String(a.hash) || (Number(k.tv) || 1) !== (Number(a.tv) || 1) || (Number(k.d) || 0) !== (a.disabled ? 1 : 0)) pushKey(a.id);
    }
    for (const id of Object.keys(K)) if (!seen.has(id)) D.admKeyPush(Number(id), null);
  } catch (e) { console.error('[ppan] admkeys sync', e); }
}

export function ppanVerify(tok: string): any {
  const p = String(tok || '').split('.');
  if (p[0] === 'v1') {
    if (!D.legacyVerify(tok)) return null;
    const a = adminRow(1); // sessions from before this build = Owner, until the owner password changes
    if (!a || a.disabled || a.hash !== D.legacyHash()) return null;
    return { id: 1, name: a.name, role: 'owner' };
  }
  if (p.length !== 5 || p[0] !== 'v2' || !D.sessionSecret()) return null;
  const a = authMaterial(Number(p[1])); // hub-v19
  const exp = Number(p[2]);
  if (!a || a.disabled || !exp || exp < now() || exp > now() + TTL + 60000) return null;
  const want = crypto.createHmac('sha256', keyFor(a)).update(p.slice(0, 4).join('.')).digest('base64url');
  if (want.length !== p[4].length || !crypto.timingSafeEqual(Buffer.from(want), Buffer.from(p[4]))) return null;
  return { id: a.id, name: a.name, role: a.role };
}
function alog(req: any, a: any, kind: string, ok: boolean, what: string) {
  try {
    const pu = parseUa(String(req.headers['user-agent'] || ''));
    const pl = place(req);
    S('INSERT INTO alog(ts,aid,name,kind,ok,ip,dev,city,what) VALUES(?,?,?,?,?,?,?,?,?)').run(now(), a?.id ?? null, a?.name ?? null, kind, ok ? 1 : 0,
      D.clientIp(req), devLabel(pu), [pl.city, pl.region].filter(Boolean).join(', '), String(what || '').slice(0, 400));
  } catch (e) { console.error('[ppan] alog', e); }
}
// Role gate used by the server's ppRequireAdmin. Viewer = analytics only; Admin = all content; Owner = also 🔐 Admins.
const VIEWER_OK = [/^\/api\/admin\/an\//, /^\/api\/admin\/me(\/|$)/, /^\/api\/admin\/v2\/overview$/];
const OWNER_ONLY = [/^\/api\/admin\/admins/, /^\/api\/admin\/alog/];
export function ppanGate(req: any, res: any, who: any): boolean {
  req.ppAdmin = who;
  const p = req.path;
  if (who.role === 'viewer' && !VIEWER_OK.some((r) => r.test(p))) {
    res.status(403).json({ ok: false, error: '👁 Viewer account sirf Analytics dekh sakta hai' });
    return false;
  }
  if (who.role !== 'owner' && OWNER_ONLY.some((r) => r.test(p))) {
    res.status(403).json({ ok: false, error: 'Ye sirf Owner kar sakta hai' });
    return false;
  }
  if (who.role !== 'owner' && p === '/api/admin/v2/op' && /^site\.clear$/.test(String(req.body?.op || ''))) {
    res.status(403).json({ ok: false, error: 'Saari videos hatana sirf Owner kar sakta hai' });
    return false;
  }
  if (req.method !== 'GET' && !/^\/api\/admin\/an\/(csv)/.test(p)) {
    const what = summarize(p, req.body);
    res.on('finish', () => alog(req, who, 'action', res.statusCode < 400, what));
  }
  return true;
}
function summarize(p: string, b: any): string {
  b = b && typeof b === 'object' && !Buffer.isBuffer(b) ? b : {};
  const out: string[] = [p.replace('/api/admin/', '')];
  if (b.op) out.push(String(b.op));
  for (const k of ['id', 'ids', 'name', 'title', 'to', 'parent', 'folder', 'chat', 'input', 'dir', 'pos', 'role', 'num', 'blocked', 'confirm']) {
    if (b[k] !== undefined) out.push(`${k}=${JSON.stringify(b[k]).slice(0, 80)}`);
  }
  if (b.set && typeof b.set === 'object') out.push('set=' + Object.keys(b.set).join(','));
  return out.join(' ');
}

// ---------- login, magic link ----------
const fails = new Map<string, number[]>();
let gfails: number[] = [];
function blockedFor(ip: string) {
  const t = now(), win = 15 * 60_000;
  const a = (fails.get(ip) || []).filter((x) => t - x < win);
  fails.set(ip, a);
  gfails = gfails.filter((x) => t - x < win);
  if (a.length >= 5) return Math.ceil((a[0] + win - t) / 1000);
  if (gfails.length >= 40) return Math.ceil((gfails[0] + win - t) / 1000);
  return 0;
}
function markFail(ip: string) { const a = fails.get(ip) || []; a.push(now()); fails.set(ip, a); gfails.push(now()); if (fails.size > 10000) fails.clear(); }
const normEmail = (e: any) => String(e || '').trim().toLowerCase();
const emailOk = (e: string) => /^[^\s@]{1,64}@[^\s@]{1,190}\.[a-z]{2,}$/i.test(e);
function mintMagic(aid: number, via: string) {
  const tok = crypto.randomBytes(24).toString('base64url');
  S('INSERT INTO magic(h,aid,exp,used,ts,via) VALUES(?,?,?,0,?,?)').run(crypto.createHash('sha256').update(tok).digest('hex'), aid, now() + 15 * 60_000, now(), via);
  return `${D.adminUrl}/#ml=${tok}`;
}
// hub-v16 SSO: MAIN admin login के साथ pp_admin cookie — Domain = वही main host, इसलिए उसके सारे subdomain
// hub admins पर browser खुद भेजता है। Path=/api/admin: user-facing API कभी cookie नहीं देखता।
function setSsoCookie(req: any, res: any, token: string) {
  const sso = D.adminSso ? D.adminSso(req) : null;
  if (sso && sso.allow && sso.domain && /^\.?[a-z0-9.-]+$/.test(sso.domain)) res.setHeader('Set-Cookie', `pp_admin=${encodeURIComponent(token)}; Path=/api/admin; Domain=${sso.domain}; Max-Age=${Math.floor(TTL / 1000)}; HttpOnly; SameSite=Lax${sso.secure ? '; Secure' : ''}`);
}
function clearSsoCookie(req: any, res: any) {
  const sso = D.adminSso ? D.adminSso(req) : null;
  if (sso && sso.domain && /^\.?[a-z0-9.-]+$/.test(sso.domain)) res.setHeader('Set-Cookie', `pp_admin=; Path=/api/admin; Domain=${sso.domain}; Max-Age=0; HttpOnly; SameSite=Lax${sso.secure ? '; Secure' : ''}`);
}
// hub-v16: bearer हमेशा मान्य; pp_admin SSO cookie सिर्फ़ तब जब host admin host हो (cookieOk)।
export function ppanTokenFrom(req: any, cookieOk: boolean): string {
  const auth = String(req?.headers?.authorization || '');
  if (auth.startsWith('Bearer ')) return auth.slice(7).trim();
  if (cookieOk) {
    const m = String(req?.headers?.cookie || '').match(/(?:^|;\s*)pp_admin=([^;]+)/);
    if (m) { try { return decodeURIComponent(m[1]); } catch { return m[1]; } }
  }
  return '';
}
// hub-v18.1: verify with fallback — purana/kharab Bearer valid SSO cookie ko dabata nahi.
// (Pehle Bearer header hote hi cookie kabhi try hi nahi hoti thi: stale stored token + sahi cookie = 401.)
export function ppanWho(req: any, cookieOk: boolean): any {
  const auth = String(req?.headers?.authorization || '');
  if (auth.startsWith('Bearer ')) {
    const who = ppanVerify(auth.slice(7).trim());
    if (who) return who;
  }
  if (cookieOk) {
    const m = String(req?.headers?.cookie || '').match(/(?:^|;\s*)pp_admin=([^;]+)/);
    if (m) {
      let t = m[1];
      try { t = decodeURIComponent(m[1]); } catch { /* keep raw */ }
      const who = ppanVerify(t);
      if (who) return who;
    }
  }
  return null;
}
function registerAuth(app: any) {
  app.post('/api/admin/login', async (req: any, res: any) => {
    res.setHeader('Cache-Control', 'no-store');
    if (!D.originOk(req)) return res.status(403).json({ ok: false, error: 'origin not allowed' });
    // hub-v16 SSO: password सिर्फ़ MAIN admin host पर — hub admin main का session ride करता है
    const ssoGate = D.adminSso ? D.adminSso(req) : null;
    if (ssoGate && !ssoGate.allow) { alog(req, null, 'login', false, 'not a main admin host'); return res.status(403).json({ ok: false, error: 'Ye hub admin hai — yahan password nahi chalta. Pehle MAIN admin me login karo, phir ye apne-aap khul jaayega.' }); }
    const ip = D.clientIp(req);
    const wait = blockedFor(ip);
    if (wait) return res.status(429).json({ ok: false, error: `Bahut galat try — ${Math.ceil(wait / 60)} min baad try karein`, retryAfter: wait });
    const b = req.body || {};
    const pw = String(b.password || '');
    const nm = String(b.name || '').trim().toLowerCase();
    let hit: any = null;
    if (pw.length >= 6 && pw.length <= 200) {
      const K = D.admKeys ? D.admKeys() : null;
      const rows: any[] = K && Object.keys(K).length
        ? Object.entries(K).map(([id, k]: any) => ({ id: Number(id), name: String(k.n || ''), email: String(k.e || ''), role: String(k.r || 'owner'), hash: String(k.h || ''), tv: Number(k.tv) || 1, disabled: Number(k.d) || 0 })).filter((a) => !a.disabled && a.hash) // hub-v19: cluster-wide login
        : S('SELECT * FROM admins WHERE disabled=0 ORDER BY id LIMIT 30').all();
      for (const a of rows.filter((a: any) => !nm || String(a.name).toLowerCase() === nm || normEmail(a.email) === nm)) if (await scryptCheckAsync(pw, a.hash)) { hit = a; break; }
    }
    if (!hit) {
      markFail(ip);
      alog(req, null, 'login', false, 'galat password');
      await new Promise((r) => setTimeout(r, 700));
      return res.status(401).json({ ok: false, error: 'Galat password' });
    }
    fails.delete(ip);
    try { S('UPDATE admins SET last_login=? WHERE id=?').run(now(), hit.id); } catch (e) { /* replicated-only row on a stale replica */ }
    alog(req, hit, 'login', true, 'password');
    const sess = issue(hit);
    setSsoCookie(req, res, sess.token);
    res.json({ ok: true, ...sess, me: { id: hit.id, name: hit.name, role: hit.role } });
  });
  // hub-v16 SSO: sign out = family cookie साफ़ (main से logout → सारे hub admins बंद)
  app.post('/api/admin/logout', (req: any, res: any) => {
    res.setHeader('Cache-Control', 'no-store');
    clearSsoCookie(req, res);
    res.json({ ok: true });
  });
  // "Password bhool gaya" → one-time link to the email set on that admin account. Never says whether the email exists.
  app.post('/api/admin/magic/request', async (req: any, res: any) => {
    res.setHeader('Cache-Control', 'no-store');
    if (!D.originOk(req)) return res.status(403).json({ ok: false, error: 'origin not allowed' });
    const same = { ok: true, message: 'Agar ye email kisi admin account par set hai, to login link bhej diya gaya hai (15 min tak, sirf 1 baar chalega). Inbox + Spam dekhein.' };
    try {
      const e = normEmail((req.body || {}).email);
      const ip = D.clientIp(req);
      if (!emailOk(e)) return res.status(400).json({ ok: false, error: 'Sahi email likhein' });
      const ke = 'e|' + crypto.createHash('sha256').update(e).digest('hex').slice(0, 32);
      const ki = 'i|' + ip;
      const hr = now() - 3600_000;
      const ce = S('SELECT count(*) c FROM mreq WHERE k=? AND ts>?').get(ke, hr).c;
      const ci = S('SELECT count(*) c FROM mreq WHERE k=? AND ts>?').get(ki, hr).c;
      S('INSERT INTO mreq(k,ts) VALUES(?,?)').run(ke, now());
      S('INSERT INTO mreq(k,ts) VALUES(?,?)').run(ki, now());
      await new Promise((r) => setTimeout(r, 400 + Math.random() * 400));
      if (ce >= 3 || ci >= 10) { alog(req, null, 'magic', false, 'rate limit'); return res.json(same); }
      const a = S('SELECT * FROM admins WHERE disabled=0 AND lower(email)=? LIMIT 1').get(e);
      if (!a) { alog(req, null, 'magic', false, 'unknown email'); return res.json(same); }
      S('INSERT INTO mailq(aid,email,ts) VALUES(?,?,?)').run(a.id, e, now());
      alog(req, a, 'magic', true, 'link requested → email queued' + (a.tg ? ' + Telegram' : ''));
      if (a.tg) {
        const url = mintMagic(a.id, 'tg');
        D.sendTg(String(a.tg), `🔐 Rojgar Bull Admin login link (${a.name})\n\n${url}\n\n⏱ 15 minute tak, sirf 1 baar chalega. Aapne nahi maanga to ignore karein.`).catch(() => {});
      }
      res.json(same);
    } catch (e) {
      console.error('[ppan] magic', e);
      res.json(same);
    }
  });
  app.post('/api/admin/magic/consume', (req: any, res: any) => {
    res.setHeader('Cache-Control', 'no-store');
    if (!D.originOk(req)) return res.status(403).json({ ok: false, error: 'origin not allowed' });
    const ip = D.clientIp(req);
    const wait = blockedFor(ip);
    if (wait) return res.status(429).json({ ok: false, error: `Bahut galat try — ${Math.ceil(wait / 60)} min baad try karein` });
    const tok = String((req.body || {}).token || '');
    const h = crypto.createHash('sha256').update(tok).digest('hex');
    const m = /^[A-Za-z0-9_-]{20,64}$/.test(tok) ? S('SELECT * FROM magic WHERE h=?').get(h) : null;
    const a = m ? adminRow(m.aid) : null;
    if (!m || m.used || m.exp < now() || !a || a.disabled) {
      markFail(ip);
      alog(req, a, 'login', false, 'magic link ' + (!m ? 'invalid' : m.used ? 'already used' : 'expired'));
      return res.status(401).json({ ok: false, error: !m ? 'Link galat hai' : m.used ? 'Ye link pehle hi use ho chuka hai — naya mangwayein' : 'Link expire ho gaya — naya mangwayein' });
    }
    const r = S('UPDATE magic SET used=? WHERE h=? AND used=0').run(now(), h);
    if (!r.changes) return res.status(401).json({ ok: false, error: 'Ye link pehle hi use ho chuka hai' });
    S('UPDATE admins SET last_login=? WHERE id=?').run(now(), a.id);
    alog(req, a, 'login', true, 'email/telegram link');
    const sess = issue(a);
    setSsoCookie(req, res, sess.token);
    res.json({ ok: true, ...sess, me: { id: a.id, name: a.name, role: a.role } });
  });
  // Mail relay (setup key): Tab's mail sender pulls pending link requests; each pull mints a fresh 15-min link.
  app.get('/api/_mailq', (req: any, res: any) => {
    if (!D.setupKeyOk(req)) return res.status(404).end();
    res.setHeader('Cache-Control', 'no-store');
    S("UPDATE mailq SET state='q' WHERE state='out' AND tries<3 AND ts>? AND ts<?").run(now() - 3600_000, now() - 10 * 60_000); // relay never acked → once more
    const rows = S("SELECT * FROM mailq WHERE state='q' ORDER BY id DESC LIMIT 20").all();
    const out: any[] = [];
    const seen = new Set<number>();
    for (const q of rows) {
      if (seen.has(q.aid)) { S("UPDATE mailq SET state='dup' WHERE id=?").run(q.id); continue; } // several taps → one mail
      seen.add(q.aid);
      const a = adminRow(q.aid);
      if (!a || a.disabled || normEmail(a.email) !== q.email || now() - q.ts > 60 * 60_000) {
        S("UPDATE mailq SET state='drop', info=? WHERE id=?").run(!a ? 'no admin' : now() - q.ts > 3600_000 ? 'too old' : 'email changed', q.id);
        continue;
      }
      S("UPDATE mailq SET state='out', tries=tries+1 WHERE id=?").run(q.id);
      out.push({ id: q.id, to: q.email, name: a.name, url: mintMagic(a.id, 'email'), asked: q.ts });
    }
    res.json({ ok: true, items: out });
  });
  app.post('/api/_mailq/ack', (req: any, res: any) => {
    if (!D.setupKeyOk(req)) return res.status(404).end();
    const b = req.body || {};
    const st = b.ok ? 'sent' : (Number(S('SELECT tries FROM mailq WHERE id=?').get(Number(b.id))?.tries || 0) >= 3 ? 'fail' : 'q');
    S('UPDATE mailq SET state=?, sent=?, info=? WHERE id=?').run(st, b.ok ? now() : null, String(b.info || '').slice(0, 300), Number(b.id));
    res.json({ ok: true, state: st });
  });
  app.post('/api/_ppan', async (req: any, res: any) => {
    if (!D.setupKeyOk(req)) return res.status(404).end();
    const b = req.body || {};
    try {
      flush();
      if (b.action === 'stats') return res.json({ ok: true, users: S('SELECT count(*) c FROM users').get().c, uv: S('SELECT count(*) c FROM uv').get().c, admins: S('SELECT id,name,role,email,disabled,tg FROM admins').all(), mailq: S('SELECT id,aid,email,ts,state,tries,sent,info FROM mailq ORDER BY id DESC LIMIT 20').all(), bytes: fs.statSync(D.dataPath('ppan.sqlite')).size });
      if (b.action === 'owner_pw' && typeof b.hash === 'string' && b.hash.startsWith('scrypt$')) { S('UPDATE admins SET hash=?, tv=tv+1, disabled=0 WHERE id=1').run(b.hash); pushKey(1); return res.json({ ok: true }); }
      if (b.action === 'user_del' && Array.isArray(b.nums)) {
        db.exec('BEGIN');
        for (const n of b.nums) { S('DELETE FROM uv WHERE num=?').run(n); S('DELETE FROM dau WHERE num=?').run(n); S('DELETE FROM users WHERE num=?').run(n); }
        db.exec('COMMIT'); uidCache.clear();
        return res.json({ ok: true });
      }
      if (b.action === 'rebuild_today') {
        // after deleting test users on the first tracking day: rebuild today's rollups from what remains (guard: tracking began today)
        const day = dayOf(now());
        const since = Number(kvGet('since', 0)) || 0;
        if (!since || dayOf(since) !== day) return res.status(400).json({ ok: false, error: 'only on the first tracking day' });
        const us = S('SELECT num, first, visits, plays FROM users').all() as any[];
        const keep = new Set(us.map((u) => u.num));
        for (const k of [...live.keys()]) if (!keep.has(k)) live.delete(k);
        const nu = us.filter((u) => dayOf(u.first) === day).length;
        const visits = us.reduce((x, u) => x + (u.visits || 0), 0);
        const plays = us.reduce((x, u) => x + (u.plays || 0), 0);
        const watch = S('SELECT coalesce(sum(sec),0) s FROM dau WHERE day=?').get(day).s;
        db.exec('BEGIN');
        S('DELETE FROM dsite WHERE day=?').run(day);
        S('INSERT INTO dsite(day,nu,visits,watch,plays) VALUES(?,?,?,?,?)').run(day, nu, visits, watch, plays);
        S('DELETE FROM ditem WHERE day=?').run(day);
        for (const r of S('SELECT item, sum(sec) s, sum(plays) p FROM uv GROUP BY item').all() as any[]) S('INSERT INTO ditem(day,item,sec,plays) VALUES(?,?,?,?)').run(day, r.item, r.s, r.p);
        db.exec('COMMIT');
        return res.json({ ok: true, day, nu, visits, watch, plays, live: live.size });
      }
      if (b.action === 'flush') return res.json({ ok: true });
      if (b.action === 'reset_tracking' && b.confirm === 'RESET') {
        // wipe visitor analytics (only allowed while it holds just a few test users)
        const n = S('SELECT count(*) c FROM users').get().c;
        if (n > Number(b.max || 5)) return res.status(400).json({ ok: false, error: `has ${n} users` });
        db.exec('BEGIN');
        for (const t of ['uv', 'dau', 'ditem', 'dsite', 'users']) db.exec(`DELETE FROM ${t}`);
        db.exec("DELETE FROM sqlite_sequence WHERE name='users'");
        db.exec('COMMIT');
        uidCache.clear(); live.clear(); lastBeat.clear(); beats = [];
        if (!b.keepSince) kvSet('since', now());
        return res.json({ ok: true, wiped: n });
      }
      res.status(400).json({ ok: false, error: 'action?' });
    } catch (e: any) { try { db.exec('ROLLBACK'); } catch {} res.status(500).json({ ok: false, error: String(e?.message || e) }); }
  });
}

// ---------- admin: analytics ----------
function itemInfo(ids: string[]) {
  const m = new Map<string, any>();
  if (!ids.length) return m;
  for (let i = 0; i < ids.length; i += 400) {
    const part = ids.slice(i, i + 400);
    const rows = S(`SELECT i.id, i.title, i.dur, i.kind, i.removed, f.name fn, s.name sn, co.name cn FROM c.items i LEFT JOIN c.nodes f ON f.id=i.folder LEFT JOIN c.nodes s ON s.id=f.parent LEFT JOIN c.nodes co ON co.id=s.parent WHERE i.id IN (${part.map(() => '?').join(',')})`).all(...part);
    for (const r of rows) m.set(r.id, { t: r.title, dur: r.dur || 0, where: [r.cn, r.sn, r.fn].filter(Boolean).join(' › '), removed: r.removed });
  }
  return m;
}
function pct(sec: number, maxpos: number, dur: number) {
  if (!dur || dur <= 0) return null;
  return Math.max(0, Math.min(100, Math.round((Math.max(maxpos || 0, 0) / dur) * 100)));
}
function rangeDay(days: number) { return dayOf(now() - (days - 1) * 86400_000); }
function summary() {
  flush();
  const t = now();
  const today = dayOf(t), d7 = rangeDay(7), d30 = rangeDay(30);
  const au = (d: string) => S('SELECT count(DISTINCT num) c FROM dau WHERE day>=?').get(d).c;
  const ws = (d: string) => S('SELECT coalesce(sum(watch),0) w, coalesce(sum(nu),0) nu, coalesce(sum(plays),0) pl, coalesce(sum(visits),0) vi FROM dsite WHERE day>=?').get(d);
  const tot = S('SELECT count(*) users, coalesce(sum(watch),0) watch, coalesce(sum(plays),0) plays FROM users').get();
  let online = 0, streams = 0;
  const cut5 = t - 5 * 60_000, cut1 = t - 75_000;
  const nowItems = new Map<string, number>();
  for (const [, v] of live) {
    if (v.t >= cut5) online++;
    if (v.play >= cut1) { streams++; if (v.item) nowItems.set(v.item, (nowItems.get(v.item) || 0) + 1); }
  }
  const chart = S('SELECT day, nu, visits, watch, plays FROM dsite WHERE day>=? ORDER BY day').all(d30);
  const auByDay = new Map(S('SELECT day, count(*) c FROM dau WHERE day>=? GROUP BY day').all(d30).map((r: any) => [r.day, r.c]));
  const days: any[] = [];
  for (let i = 29; i >= 0; i--) {
    const d = dayOf(t - i * 86400_000);
    const r = chart.find((x: any) => x.day === d) || { nu: 0, visits: 0, watch: 0, plays: 0 };
    days.push({ day: d, au: auByDay.get(d) || 0, nu: r.nu, visits: r.visits, watch: r.watch, plays: r.plays });
  }
  const yday = days[days.length - 2] || {};
  const top = S('SELECT item, sum(sec) sec, sum(plays) plays FROM ditem WHERE day>=? GROUP BY item ORDER BY sec DESC LIMIT 10').all(d7);
  const nowList = [...nowItems.entries()].sort((a, b) => b[1] - a[1]).slice(0, 10);
  const info = itemInfo([...top.map((x: any) => x.item), ...nowList.map((x) => x[0])]);
  const content = S(`SELECT coalesce(sum(kind='v'),0) v, coalesce(sum(kind='p'),0) p, coalesce(sum(size),0) bytes, coalesce(sum(CASE WHEN kind='v' THEN dur ELSE 0 END),0) dur FROM c.items WHERE removed=0`).get();
  const dev = S(`SELECT os k, count(*) c FROM users WHERE last>=? GROUP BY os ORDER BY c DESC LIMIT 8`).all(t - 30 * 86400_000);
  const geo = S(`SELECT coalesce(nullif(region,''),'?') k, count(*) c FROM users WHERE last>=? GROUP BY k ORDER BY c DESC LIMIT 10`).all(t - 30 * 86400_000);
  const h = D.health() || {};
  return {
    ok: true, at: t,
    live: { online, streams, serverStreams: D.liveStreams(), watching: nowList.map(([id, n]) => ({ id, n, ...(info.get(id) || { t: '?' }) })) },
    today: { au: au(today), ...ws(today) }, d7: { au: au(d7), ...ws(d7) }, d30: { au: au(d30), ...ws(d30) },
    yday: { au: yday.au || 0, nu: yday.nu || 0, w: yday.watch || 0, pl: yday.plays || 0 },
    all: { users: tot.users, watch: tot.watch, plays: tot.plays, since: kvGet('since', null) },
    days, top7: top.map((x: any) => ({ id: x.item, sec: x.sec, plays: x.plays, ...(info.get(x.item) || { t: '(hata di gayi)' }) })),
    content, dev, geo,
    health: { ...h, errors24h: errors24h(), lastItemAt: (() => { try { return S('SELECT max(created) t FROM c.items').get().t || null; } catch { return null; } })(),
      queue: (() => { try { return S("SELECT state, count(*) c FROM c.queue GROUP BY state").all(); } catch { return []; } })(),
      backupAt: (() => { try { const r = S("SELECT v FROM c.kv WHERE k='bak'").get(); return r ? JSON.parse(r.v).at || null : null; } catch { return null; } })(),
      dbBytes: (() => { try { return fs.statSync(D.dataPath('ppan.sqlite')).size; } catch { return 0; } })() },
  };
}
let ctMemo: { at: number; v: any } | null = null;
export function ppanInvalidateCatalog() { ctMemo=null; } // lean: tree computed at most every 30 s
function contentTree() {
  flush();
  const nodes = S('SELECT id, kind, parent, name, hidden, sys, ord FROM c.nodes ORDER BY ord').all();
  const per = S(`SELECT folder, coalesce(sum(kind='v'),0) v, coalesce(sum(kind='p'),0) p, coalesce(sum(size),0) bytes, coalesce(sum(CASE WHEN kind='v' THEN dur ELSE 0 END),0) dur FROM c.items WHERE removed=0 GROUP BY folder`).all();
  const w = S(`SELECT i.folder, coalesce(sum(u.sec),0) sec, count(DISTINCT u.num) users FROM uv u JOIN c.items i ON i.id=u.item GROUP BY i.folder`).all();
  const pm = new Map(per.map((r: any) => [r.folder, r]));
  const wm = new Map(w.map((r: any) => [r.folder, r]));
  const byId = new Map<string, any>();
  for (const n of nodes) byId.set(n.id, { id: n.id, kind: n.kind, name: n.name, hidden: n.hidden, sys: n.sys, kids: [], v: 0, p: 0, bytes: 0, dur: 0, sec: 0, users: 0, parent: n.parent });
  const roots: any[] = [];
  for (const n of byId.values()) { const par = n.parent ? byId.get(n.parent) : null; if (par) par.kids.push(n); else if (n.kind === 'course') roots.push(n); }
  const fill = (n: any) => {
    const a: any = pm.get(n.id), b: any = wm.get(n.id);
    if (a) { n.v += a.v; n.p += a.p; n.bytes += a.bytes; n.dur += a.dur; }
    if (b) { n.sec += b.sec; n.users += b.users; }
    for (const k of n.kids) { fill(k); n.v += k.v; n.p += k.p; n.bytes += k.bytes; n.dur += k.dur; n.sec += k.sec; }
    delete n.parent;
  };
  roots.forEach(fill);
  const orphan = S(`SELECT count(*) c FROM c.items i LEFT JOIN c.nodes f ON f.id=i.folder WHERE i.removed=0 AND f.id IS NULL`).get().c;
  return { ok: true, courses: roots, orphan };
}
function userList(q: any) {
  flush();
  const sort = ({ watch: 'watch', last: 'last', first: 'first', num: 'num', vids: 'vids', visits: 'visits' } as any)[String(q.sort || 'last')] || 'last';
  const dir = q.dir === 'asc' ? 'ASC' : 'DESC';
  const p = Math.max(0, Number(q.p) || 0);
  const s = String(q.q || '').trim();
  const where: string[] = []; const args: any[] = [];
  if (s) {
    const n = numOf(s);
    if (n) { where.push('num=?'); args.push(n); }
    else { where.push('(city LIKE ? OR region LIKE ? OR os LIKE ? OR br LIKE ? OR note LIKE ?)'); for (let i = 0; i < 5; i++) args.push('%' + s.slice(0, 40) + '%'); }
  }
  if (q.f === 'blocked') where.push('blocked=1');
  if (q.f === 'online') { where.push('last>=?'); args.push(now() - 5 * 60_000); }
  if (q.f === 'today') { where.push('last>=?'); args.push(Date.parse(dayOf(now()) + 'T00:00:00+05:30')); }
  if (q.f === 'new') { where.push('first>=?'); args.push(now() - 7 * 86400_000); }
  if (q.f === 'watchers') where.push('watch>0');
  const W = where.length ? 'WHERE ' + where.join(' AND ') : '';
  const total = S(`SELECT count(*) c FROM users ${W}`).get(...args).c;
  const rows = S(`SELECT num, first, last, visits, dev, os, br, city, region, country, watch, vids, plays, blocked, note, lastv, lastw FROM users ${W} ORDER BY ${sort} ${dir}, num DESC LIMIT 50 OFFSET ?`).all(...args, p * 50);
  const info = itemInfo(rows.map((r: any) => r.lastv).filter(Boolean));
  const cut = now() - 5 * 60_000;
  return { ok: true, total, more: (p + 1) * 50 < total, users: rows.map((r: any) => ({ id: ppid(r.num), ...r, online: (live.get(r.num)?.t || 0) >= cut, lastTitle: r.lastv ? info.get(r.lastv)?.t || '' : '' })) };
}
function userDetail(id: any) {
  flush();
  const n = numOf(id);
  const u = n ? S('SELECT num, first, last, visits, dev, os, br, city, region, country, watch, vids, plays, blocked, note FROM users WHERE num=?').get(n) : null;
  if (!u) return { ok: false, error: 'User nahi mila' };
  const rows = S('SELECT item, sec, pos, maxpos, dur, first, last, plays FROM uv WHERE num=? ORDER BY last DESC LIMIT 500').all(n);
  const info = itemInfo(rows.map((r: any) => r.item));
  const days = S('SELECT day, sec FROM dau WHERE num=? ORDER BY day DESC LIMIT 30').all(n);
  const lv = live.get(n);
  return { ok: true, user: { id: ppid(n), ...u, online: (lv?.t || 0) >= now() - 5 * 60_000, nowItem: lv && lv.play >= now() - 75_000 ? info.get(lv.item)?.t || lv.item : '' },
    videos: rows.map((r: any) => { const it = info.get(r.item) || {}; const d = r.dur || it.dur || 0; return { id: r.item, t: it.t || '(hata di gayi)', where: it.where || '', sec: r.sec, pos: r.pos, dur: d, pct: pct(r.sec, r.maxpos, d), first: r.first, last: r.last, plays: r.plays }; }),
    days };
}
function videoDetail(id: string) {
  flush();
  const info = itemInfo([id]).get(id);
  if (!info) return { ok: false, error: 'Video nahi mili' };
  const agg = S('SELECT count(*) users, coalesce(sum(sec),0) sec, coalesce(sum(plays),0) plays, coalesce(avg(CASE WHEN dur>0 THEN min(1.0, maxpos/dur) END),0) avgc FROM uv WHERE item=?').get(id);
  const rows = S('SELECT num, sec, pos, maxpos, dur, first, last, plays FROM uv WHERE item=? ORDER BY sec DESC LIMIT 500').all(id);
  const days = S('SELECT day, sec, plays FROM ditem WHERE item=? ORDER BY day DESC LIMIT 30').all(id);
  return { ok: true, video: { id, ...info, ...agg, avgPct: Math.round((agg.avgc || 0) * 100) },
    viewers: rows.map((r: any) => { const d = r.dur || info.dur || 0; return { id: ppid(r.num), sec: r.sec, pos: r.pos, dur: d, pct: pct(r.sec, r.maxpos, d), first: r.first, last: r.last, plays: r.plays }; }), days };
}
function videoList(q: any) {
  flush();
  const days = Number(q.days) || 0;
  const p = Math.max(0, Number(q.p) || 0);
  const sort = q.sort === 'plays' ? 'plays' : q.sort === 'users' ? 'users' : 'sec';
  let rows: any[];
  if (days > 0) rows = S(`SELECT item, sum(sec) sec, sum(plays) plays, 0 users FROM ditem WHERE day>=? GROUP BY item ORDER BY ${sort === 'users' ? 'sec' : sort} DESC LIMIT 50 OFFSET ?`).all(rangeDay(days), p * 50);
  else rows = S(`SELECT item, sum(sec) sec, sum(plays) plays, count(*) users FROM uv GROUP BY item ORDER BY ${sort} DESC LIMIT 50 OFFSET ?`).all(p * 50);
  const info = itemInfo(rows.map((r) => r.item));
  return { ok: true, more: rows.length === 50, videos: rows.map((r) => ({ id: r.item, sec: r.sec, plays: r.plays, users: r.users, ...(info.get(r.item) || { t: '(hata di gayi)' }) })) };
}
function csvCell(v: any) { const s = v == null ? '' : String(v); return /[",\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s; }
const isoIST = (t: any) => (t ? new Date(Number(t) + IST_MS).toISOString().replace('T', ' ').slice(0, 19) : '');
function csv(type: string): string {
  flush();
  const lines: string[] = [];
  if (type === 'videos') {
    const rows = S('SELECT item, sum(sec) sec, sum(plays) plays, count(*) users FROM uv GROUP BY item ORDER BY sec DESC').all();
    const info = itemInfo(rows.map((r: any) => r.item));
    lines.push('video,where,watch_minutes,plays,users');
    for (const r of rows) { const it = info.get(r.item) || {}; lines.push([it.t || r.item, it.where || '', (r.sec / 60).toFixed(1), r.plays, r.users].map(csvCell).join(',')); }
  } else if (type === 'watch') {
    lines.push('user_id,video,where,watched_minutes,completion_pct,last_position_min,first_watched_ist,last_watched_ist');
    const rows = S('SELECT num, item, sec, pos, maxpos, dur, first, last FROM uv ORDER BY num, last DESC LIMIT 200000').all();
    const info = itemInfo([...new Set(rows.map((r: any) => r.item))] as string[]);
    for (const r of rows) { const it = info.get(r.item) || {}; const d = r.dur || it.dur || 0; lines.push([ppid(r.num), it.t || r.item, it.where || '', (r.sec / 60).toFixed(1), pct(r.sec, r.maxpos, d) ?? '', ((r.pos || 0) / 60).toFixed(1), isoIST(r.first), isoIST(r.last)].map(csvCell).join(',')); }
  } else {
    lines.push('user_id,first_seen_ist,last_seen_ist,visits,device,os,browser,city,state,country,watch_minutes,videos,plays,blocked,note');
    const rows = S('SELECT * FROM users ORDER BY num').all();
    for (const r of rows) lines.push([ppid(r.num), isoIST(r.first), isoIST(r.last), r.visits, r.dev, r.os, r.br, r.city, r.region, r.country, (r.watch / 60).toFixed(1), r.vids, r.plays, r.blocked ? 'yes' : '', r.note || ''].map(csvCell).join(','));
  }
  return '\ufeff' + lines.join('\n') + '\n';
}

// ---------- admin routes ----------
function registerAdmin(app: any, requireAdmin: (req: any, res: any) => boolean) {
  const G = (path: string, fn: (req: any) => any) => app.get(path, (req: any, res: any) => {
    if (!requireAdmin(req, res)) return;
    try { const r = fn(req); res.status(r && r.ok === false ? 404 : 200).json(r); } catch (e: any) { console.error('[ppan]', path, e); res.status(500).json({ ok: false, error: String(e?.message || e) }); }
  });
  const P = (path: string, fn: (req: any, who: any) => Promise<any> | any) => app.post(path, async (req: any, res: any) => {
    if (!requireAdmin(req, res)) return;
    try { const r = await fn(req, req.ppAdmin); res.status(r && r.ok === false ? 400 : 200).json(r); } catch (e: any) { console.error('[ppan]', path, e); res.status(500).json({ ok: false, error: String(e?.message || e) }); }
  });
  G('/api/admin/me', (req) => { const a = adminRow(req.ppAdmin.id); return { ok: true, me: { id: a.id, name: a.name, role: a.role, email: a.email || '', tg: a.tg || '' } }; });
  G('/api/admin/an/summary', () => summary());
  G('/api/admin/an/content', () => { if (!ctMemo || Date.now() - ctMemo.at > 5000) ctMemo = { at: Date.now(), v: contentTree() }; return ctMemo.v; });
  G('/api/admin/an/users', (req) => userList(req.query || {}));
  G('/api/admin/an/user', (req) => userDetail(req.query.id));
  G('/api/admin/an/video', (req) => videoDetail(String(req.query.id || '')));
  G('/api/admin/an/videos', (req) => videoList(req.query || {}));
  app.get('/api/admin/an/csv', (req: any, res: any) => {
    if (!requireAdmin(req, res)) return;
    const type = ['users', 'videos', 'watch'].includes(String(req.query.type)) ? String(req.query.type) : 'users';
    alog(req, req.ppAdmin, 'action', true, 'csv export ' + type);
    res.setHeader('Content-Type', 'text/csv; charset=utf-8');
    res.setHeader('Content-Disposition', `attachment; filename="padhaipath_${type}_${dayOf(now())}.csv"`);
    res.send(csv(type));
  });
  P('/api/admin/an/block', (req) => {
    const b = req.body || {};
    const n = numOf(b.id);
    if (!n || !S('SELECT 1 x FROM users WHERE num=?').get(n)) return { ok: false, error: 'User nahi mila' };
    if (b.blocked !== undefined) S('UPDATE users SET blocked=? WHERE num=?').run(b.blocked ? 1 : 0, n);
    if (b.note !== undefined) S('UPDATE users SET note=? WHERE num=?').run(String(b.note).slice(0, 200), n);
    uidCache.clear();
    return { ok: true };
  });
  P('/api/admin/an/settings', (req) => {
    const b = req.body || {};
    if (typeof b.blockMsg === 'string') kvSet('blockMsg', b.blockMsg.slice(0, 300));
    if (b.daily !== undefined) kvSet('daily', !!b.daily);
    return { ok: true, blockMsg: blockMsg(), daily: !!kvGet('daily', false) };
  });
  G('/api/admin/an/settings', () => ({ ok: true, blockMsg: blockMsg(), daily: !!kvGet('daily', false) }));
  // own account
  P('/api/admin/me/password', async (req, who) => {
    const b = req.body || {};
    const a = adminRow(who.id);
    if (!(await scryptCheckAsync(String(b.old || ''), a.hash))) return { ok: false, error: 'Purana password galat hai' };
    const err = await pwProblem(String(b.new || ''), a.id);
    if (err) return { ok: false, error: err };
    S('UPDATE admins SET hash=?, tv=tv+1 WHERE id=?').run(await scryptHashAsync(String(b.new)), a.id);
    pushKey(a.id);
    return { ok: true, ...issue(adminRow(a.id)), message: 'Password badal gaya. Baaki devices se logout ho gaye.' };
  });
  P('/api/admin/me/email', (req, who) => {
    const e = normEmail((req.body || {}).email);
    if (e && !emailOk(e)) return { ok: false, error: 'Sahi email likhein' };
    if (e && S('SELECT 1 x FROM admins WHERE lower(email)=? AND id<>?').get(e, who.id)) return { ok: false, error: 'Ye email kisi aur admin par hai' };
    S('UPDATE admins SET email=? WHERE id=?').run(e, who.id);
    return { ok: true, email: e };
  });
  P('/api/admin/me/logout-all', (_req, who) => { S('UPDATE admins SET tv=tv+1 WHERE id=?').run(who.id); pushKey(who.id); return { ok: true, ...issue(adminRow(who.id)) }; });
  // owner: admins
  G('/api/admin/admins', () => ({ ok: true, admins: S('SELECT id, name, email, role, tg, created, by, disabled, last_login FROM admins ORDER BY id').all() }));
  P('/api/admin/admins/op', async (req, who) => {
    const b = req.body || {};
    const id = Number(b.id) || 0;
    const roleOk = (r: any) => ['owner', 'admin', 'viewer'].includes(r);
    if (b.op === 'create') {
      const name = String(b.name || '').trim().slice(0, 40);
      if (!name) return { ok: false, error: 'Naam likhein' };
      if (S('SELECT 1 x FROM admins WHERE lower(name)=?').get(name.toLowerCase())) return { ok: false, error: 'Is naam ka admin pehle se hai' };
      if (S('SELECT count(*) c FROM admins').get().c >= 25) return { ok: false, error: 'Max 25 admin' };
      const role = roleOk(b.role) ? b.role : 'admin';
      const e = normEmail(b.email);
      if (e && !emailOk(e)) return { ok: false, error: 'Sahi email likhein' };
      if (e && S('SELECT 1 x FROM admins WHERE lower(email)=?').get(e)) return { ok: false, error: 'Ye email kisi aur admin par hai' };
      const err = await pwProblem(String(b.password || ''), 0);
      if (err) return { ok: false, error: err };
      const r = S('INSERT INTO admins(name,email,role,hash,tg,created,by) VALUES(?,?,?,?,?,?,?)').run(name, e, role, await scryptHashAsync(String(b.password)), String(b.tg || '').replace(/[^0-9-]/g, '').slice(0, 20), now(), who.name);
      pushKey(Number(r.lastInsertRowid));
      return { ok: true, id: Number(r.lastInsertRowid) };
    }
    const a = adminRow(id);
    if (!a) return { ok: false, error: 'Admin nahi mila' };
    const owners = () => S("SELECT count(*) c FROM admins WHERE role='owner' AND disabled=0").get().c;
    if (b.op === 'delete') {
      if (a.id === who.id) return { ok: false, error: 'Apna khud ka account delete nahi kar sakte' };
      if (a.role === 'owner' && owners() <= 1) return { ok: false, error: 'Kam se kam 1 Owner zaroori hai' };
      S('DELETE FROM admins WHERE id=?').run(id);
      S('DELETE FROM magic WHERE aid=?').run(id);
      pushKey(id); // null push: entry hat jaati hai, us admin ke saare tokens turant mar jaate hain
      return { ok: true };
    }
    if (b.op === 'update') {
      if (b.name !== undefined) {
        const name = String(b.name || '').trim().slice(0, 40);
        if (!name) return { ok: false, error: 'Naam likhein' };
        if (S('SELECT 1 x FROM admins WHERE lower(name)=? AND id<>?').get(name.toLowerCase(), id)) return { ok: false, error: 'Is naam ka admin pehle se hai' };
        S('UPDATE admins SET name=? WHERE id=?').run(name, id);
        pushKey(id);
      }
      if (b.email !== undefined) {
        const e = normEmail(b.email);
        if (e && !emailOk(e)) return { ok: false, error: 'Sahi email likhein' };
        if (e && S('SELECT 1 x FROM admins WHERE lower(email)=? AND id<>?').get(e, id)) return { ok: false, error: 'Ye email kisi aur admin par hai' };
        S('UPDATE admins SET email=? WHERE id=?').run(e, id);
      }
      if (b.tg !== undefined) S('UPDATE admins SET tg=? WHERE id=?').run(String(b.tg || '').replace(/[^0-9-]/g, '').slice(0, 20), id);
      if (b.role !== undefined && roleOk(b.role) && b.role !== a.role) {
        if (a.role === 'owner' && owners() <= 1) return { ok: false, error: 'Kam se kam 1 Owner zaroori hai' };
        if (a.id === who.id) return { ok: false, error: 'Apna role khud nahi badal sakte' };
        S('UPDATE admins SET role=?, tv=tv+1 WHERE id=?').run(b.role, id);
        pushKey(id);
      }
      if (b.disabled !== undefined) {
        if (a.id === who.id) return { ok: false, error: 'Apna account khud band nahi kar sakte' };
        if (b.disabled && a.role === 'owner' && owners() <= 1) return { ok: false, error: 'Kam se kam 1 Owner zaroori hai' };
        S('UPDATE admins SET disabled=?, tv=tv+1 WHERE id=?').run(b.disabled ? 1 : 0, id);
        pushKey(id);
      }
      return { ok: true };
    }
    if (b.op === 'setpw') {
      const err = await pwProblem(String(b.password || ''), id);
      if (err) return { ok: false, error: err };
      S('UPDATE admins SET hash=?, tv=tv+1 WHERE id=?').run(await scryptHashAsync(String(b.password)), id);
      pushKey(id);
      return { ok: true };
    }
    if (b.op === 'logout') { S('UPDATE admins SET tv=tv+1 WHERE id=?').run(id); pushKey(id); return { ok: true }; }
    return { ok: false, error: 'op?' };
  });
  G('/api/admin/alog', (req) => {
    const kind = String(req.query.kind || '');
    const p = Math.max(0, Number(req.query.p) || 0);
    const where = kind === 'login' ? "WHERE kind IN ('login','magic')" : kind === 'action' ? "WHERE kind='action'" : '';
    const rows = S(`SELECT id, ts, aid, name, kind, ok, ip, dev, city, what FROM alog ${where} ORDER BY id DESC LIMIT 100 OFFSET ?`).all(p * 100);
    return { ok: true, rows, more: rows.length === 100, mail: S('SELECT id, aid, ts, state, tries, sent, info FROM mailq ORDER BY id DESC LIMIT 10').all() };
  });
}
async function pwProblem(pw: string, selfId: number): Promise<string> {
  if (pw.length < 8) return 'Password kam se kam 8 akshar ka ho';
  if (pw.length > 100) return 'Password bahut lamba hai';
  // password-only login must find exactly one account → no two admins may share a password
  for (const a of S('SELECT id, hash FROM admins WHERE id<>?').all(selfId)) if (await scryptCheckAsync(pw, a.hash)) return 'Ye password kisi aur admin ka hai — alag password rakhein';
  return '';
}

// ---------- daily summary to the owner on Telegram (off by default) ----------
async function dailyTick() {
  try {
    if (!kvGet('daily', false)) return;
    const ist = new Date(now() + IST_MS);
    if (ist.getUTCHours() !== 21) return;
    const d = dayOf(now());
    if (kvGet('dailySent', '') === d) return;
    kvSet('dailySent', d);
    const s = summary();
    const m = (x: number) => (x >= 3600 ? (x / 3600).toFixed(1) + ' ghante' : Math.round(x / 60) + ' min');
    const top = s.top7.slice(0, 3).map((x: any, i: number) => `${i + 1}. ${x.t} — ${m(x.sec)}`).join('\n');
    const owner = adminRow(1);
    if (owner?.tg) await D.sendTg(String(owner.tg), `📊 ${process.env.SITE_NAME || 'Rojgar Bull'} — aaj (${d})\n👥 Users: ${s.today.au} (naye ${s.today.nu})\n⏱ Watchtime: ${m(s.today.w)}\n▶️ Plays: ${s.today.pl}\n\n🔥 Top (7 din):\n${top || '—'}`);
  } catch (e) { console.error('[ppan] daily', e); }
}

export function ppanInit(deps: PPANDeps, express: any, requireAdmin: (req: any, res: any) => boolean) {
  D = deps;
  openDb();
  // hub-v19.1: first boot after the upgrade — publish local admins to the replicated map. When this runs before
  // the node wins the lease, the leader-only wiring drops it; onLeader re-runs ppanAdmKeysSync after the win.
  ppanAdmKeysSync();
  if (!kvGet('since', null)) kvSet('since', now());
  registerPublic(deps.app, express);
  registerAuth(deps.app);
  registerAdmin(deps.app, requireAdmin);
  setInterval(flush, 10_000).unref?.();
  setInterval(prune, 3600_000).unref?.();
  setInterval(() => dailyTick(), 60_000).unref?.();
  setTimeout(prune, 30_000).unref?.();
  process.on('beforeExit', flush);
  for (const sig of ['SIGTERM', 'SIGINT'] as const) process.once(sig, () => { try { flush(); } catch {} process.exit(0); });
  console.log('[ppan] ready', S('SELECT count(*) c FROM users').get().c, 'users', S('SELECT count(*) c FROM admins').get().c, 'admins');
}
