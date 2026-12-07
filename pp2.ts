
// ===================== PADHAI PATH v2 (Tab, Nov 1 2026) =====================
// Indexed catalog (SQLite WAL), auto-detected sources, ingestion queue, paginated public API,
// admin v2 API. Public responses never carry chat names/ids, message ids or file ids.
import crypto from 'crypto';
import fs from 'fs';
import path from 'path';
import zlib from 'zlib';
import { createReaderSystem, readerTelegram, type V3Deps } from './pp3.js';
import { createPeople } from './people.js';
import { createUserbot, createUserbotPool, dedupeSessionRows, envSessionBlocked, filterSessionsForNode, resetSharedUserbot, userbotConnStatus, userbotWeakBox, type UserbotPool } from './userbot.js';
import { createSecrets, type SecretStore } from './secrets.js';
import { DatabaseSync } from 'node:sqlite';
import { makeResponseCache, sendCatalogJson } from './response-cache.js';
import { type Video } from './video-ingest.js';

export interface PP2Deps {
  app: any;
  userbotClient?: () => Promise<any>; // tests only: replaces the real Telegram userbot client
  isLeader?: () => boolean; // multi-node: only the leader runs Telegram/ingest jobs
  nodeId?: () => string; // multi-node: stable id of THIS node (userbot sessions are pinned to one node)
  dataPath: (n: string) => string;
  token: () => string;
  apiRoot: string;
  storageChat: () => string;
  ownerIds: () => Set<number>;
  requireAdmin: (req: any, res: any) => boolean;
  requireOwner: (req: any, res: any) => boolean;
  telegramEnabled: boolean;
  cacheMetrics?: () => void;
  autoJobs?: boolean;
  readerOptions?: Pick<V3Deps,'now'|'env'|'telegram'|'copySpacingMs'>;
  getMtproto: () => Promise<any>;
  adminUrl: string;
  sim: () => any[] | null;
  botUsername?: () => string;
}

let D: PP2Deps;
let db: any;
const PAGE = 50;
const now = () => Date.now();
const rid = (p: string) => p + crypto.randomBytes(8).toString('base64url').replace(/[-_]/g, 'x');

export function pp2Ready() { return !!db; }

function q(sql: string) {
  return db.prepare(sql);
}
const stmtCache = new Map<string, any>();
function S(sql: string) {
  let s = stmtCache.get(sql);
  if (!s) { s = db.prepare(sql); stmtCache.set(sql, s); }
  return s;
}
function kvGet(k: string, d: any = null) {
  const r = S('SELECT v FROM kv WHERE k=?').get(k);
  if (!r) return d;
  try { return JSON.parse(r.v); } catch { return d; }
}
function kvSet(k: string, v: any) {
  S('INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v').run(k, JSON.stringify(v));
}
let dirty = false;
const cache = makeResponseCache();
let readerSystem: ReturnType<typeof createReaderSystem> | undefined;
let peopleSystem: ReturnType<typeof createPeople> | undefined;
let userbotSystem: ReturnType<typeof createUserbot> | undefined;
let pp2Secrets: SecretStore | undefined;
let ubPool: UserbotPool | undefined;
let envAdoptedUb = ''; // secret id whose session we copied into env.TELEGRAM_USERBOT_SESSION ('' = env value is the server's own)
const myNodeId = () => String(D?.nodeId?.() || '');
const ubPin = (id: string) => String(kvGet('ub_node:' + id, '') || '');
function storedUserbotSessions(): { id: string; label: string; hint: string; value: string }[] {
  if (!pp2Secrets?.available()) return [];
  return pp2Secrets.list('userbot_session')
    .map((r: any) => ({ id: r.id, label: r.label, hint: r.hint, value: String(pp2Secrets!.get(r.id) || '') }))
    .filter((s: any) => s.value);
}
/** A gramJS session is single-connection: this node may CONNECT a pinned session only when it owns the pin, and an
 *  unpinned session only while it leads. Without this, every node that pulls the cluster snapshot ends up with the
 *  same sessions and the nodes kick each other off Telegram in a reconnect storm. */
function usableUserbotSessions() { return filterSessionsForNode(dedupeSessionRows(storedUserbotSessions(), ubPin, (...a: any[]) => console.log(...a)), ubPin, myNodeId(), lead()); }
/** userbot session added from the owner's chat/admin: decrypt into the process env, but only a session this node may use */
function applyStoredUserbot(): boolean {
  const env: any = D.readerOptions?.env || process.env;
  if (env.TELEGRAM_USERBOT_SESSION_FIXED) return false;
  // Env-vs-store conflict: the same string pinned to another node (or leader-only) means this node must NOT
  // connect it — two connectors for one single-connection session storm. Drop it here and log the way out.
  // PP_DOWNLOAD_NODE=1: this node owns its env session (downloads are served here); the operator guarantees no other node connects it
  const blocked = env.PP_DOWNLOAD_NODE === '1' ? null : envSessionBlocked(String(env.TELEGRAM_USERBOT_SESSION || ''), storedUserbotSessions(), ubPin, myNodeId(), lead());
  if (blocked) {
    console.log(`[userbot] env session matches stored session ${blocked.id}${blocked.pin ? ` pinned to ${blocked.pin}` : ' (unpinned, leader-only)'} — this node will NOT connect it; remove it from this node's env or fix the pin`);
    delete env.TELEGRAM_USERBOT_SESSION; envAdoptedUb = '';
    return false;
  }
  const u = usableUserbotSessions()[0] || null;
  if (u) { env.TELEGRAM_USERBOT_SESSION = u.value; envAdoptedUb = u.id; }
  else if (envAdoptedUb) { delete env.TELEGRAM_USERBOT_SESSION; envAdoptedUb = ''; } // step down / unpinned: drop only what WE adopted
  return Boolean(u);
}
/** after add/remove of a chat userbot session or a leadership change: refresh env fallback, pool and the shared primary connection */
async function refreshUserbots(): Promise<void> {
  const env: any = D.readerOptions?.env || process.env;
  const before = env.TELEGRAM_USERBOT_SESSION;
  applyStoredUserbot();
  ubPool?.reload();
  if (env.TELEGRAM_USERBOT_SESSION !== before) await resetSharedUserbot();
}
export async function pp2RefreshUserbots() { await refreshUserbots(); }
let mutations = 0;
// Wall-clock ms of the last local mutation, persisted in _sync_meta so a restarted node still knows how fresh its
// local sqlite is. The cluster layer compares this against cl_snapshot.at_ms and never lets an older snapshot wipe
// newer local data. last_mut_ms is NOT bumped when a cluster snapshot is applied (see pp2AfterApply).
let lastMutMs = 0;
let lastMutFlush = 0;
let lastAppliedMs = 0; // at_ms of the newest cluster snapshot we applied (content freshness, persisted)
let appliedKey = '';   // identity of that snapshot (persisted; '' = no known lineage)
function metaSet(k: string, v: string) { try { db?.prepare('INSERT INTO _sync_meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v').run(k, v); } catch { /* db not open yet */ } }
function flushMut() {
  if (!lastMutMs || lastMutMs === lastMutFlush) return;
  try { metaSet('last_mut_ms', String(lastMutMs)); lastMutFlush = lastMutMs; } catch { /* db not open yet */ }
}
let changeHook: (() => void) | null = null;
/** live updates: called after every catalog change on this node (local write or applied snapshot) */
export function pp2OnChange(f: (() => void) | null) { changeHook = f; }
function touch() { dirty = true; mutations++; cache.clear(); try { changeHook?.(); } catch {} D.cacheMetrics?.(); lastMutMs = Date.now(); if (lastMutMs - lastMutFlush > 1000) flushMut(); }
/** Bookkeeping writes (the bot call log) replicate with the next real push but must NOT mark the catalog fresh:
 *  otherwise an active bot keeps lastMutMs ahead of the last push and the leader re-serializes the whole
 *  catalog into PG every sync tick (hub-v11). No changeHook either: nothing user-visible changed. */
function touchSoft() { dirty = true; mutations++; cache.clear(); D.cacheMetrics?.(); }
/** cluster hooks: change counter, local db handle, local freshness, and cache reset after a replica applies a snapshot */
// hub-v19: cluster-replicated admin auth material (ppan reads/writes via server wiring). kv 'admKeys' rides the
// cluster snapshot like the rest of kv; touch() marks a mutation so the leader pushes it in the next sync slot.
export function pp2AdmKeysGet(): any { return kvGet('admKeys', null); }
export function pp2AdmKeyPut(id: number, rec: any): void {
  const all = kvGet('admKeys', {}) || {};
  if (rec) all[String(id)] = { ...rec, u: Date.now() };
  else delete all[String(id)];
  kvSet('admKeys', all);
  touch();
}
export function pp2Mutations() { return mutations; }
export function pp2LastMutMs() { return lastMutMs; }
/** content freshness = newest of local mutations and applied snapshots */
export function pp2FreshMs() { return Math.max(lastMutMs, lastAppliedMs); }
export function pp2AppliedKey() { return appliedKey; }
/** true when the local db holds real catalog content (a wiped node returns false and recovers by pulling) */
export function pp2HasData() { try { return !!(db?.prepare('SELECT (SELECT count(*) FROM items)+(SELECT count(*) FROM staged_batches) c').get()?.c); } catch { return false; } }
export function pp2FlushMut() { flushMut(); }
export function pp2Db() { return db; }
export function pp2AfterApply(meta?: { key: string; atMs: number }) {
  dirty = true; mutations++; cache.clear(); try { changeHook?.(); } catch {} D.cacheMetrics?.(); // apply is not a local mutation: keep lastMutMs
  if (meta && meta.atMs >= lastAppliedMs) { lastAppliedMs = meta.atMs; appliedKey = meta.key; metaSet('applied_ms', String(lastAppliedMs)); metaSet('applied_key', appliedKey); }
}
const lead = () => (D?.isLeader ? D.isLeader() : true);
function cached(key: string, fn: () => any) { return cache.get(key, fn); }

function openDb() {
  const file = D.dataPath('pp2.sqlite');
  db = new DatabaseSync(file);
  db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000; PRAGMA cache_size=-20000; PRAGMA temp_store=MEMORY;`);
  db.exec(`
  CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT);
  CREATE TABLE IF NOT EXISTS _sync_meta(k TEXT PRIMARY KEY, v TEXT);
  CREATE TABLE IF NOT EXISTS nodes(
    id TEXT PRIMARY KEY, kind TEXT NOT NULL, parent TEXT, name TEXT NOT NULL, ord REAL NOT NULL DEFAULT 0,
    hidden INTEGER NOT NULL DEFAULT 0, banner TEXT, color TEXT, code TEXT, sys TEXT, created INTEGER);
  CREATE INDEX IF NOT EXISTS nodes_parent ON nodes(parent, ord);
  CREATE TABLE IF NOT EXISTS items(
    id TEXT PRIMARY KEY, kind TEXT NOT NULL, folder TEXT, ord REAL NOT NULL, title TEXT NOT NULL,
    dur INTEGER, size INTEGER, mime TEXT, w INTEGER, h INTEGER, fuid TEXT NOT NULL, fid TEXT, thumb TEXT,
    schat TEXT NOT NULL, smsg INTEGER NOT NULL, src TEXT, srcmsg INTEGER,
    hidden INTEGER NOT NULL DEFAULT 0, removed INTEGER NOT NULL DEFAULT 0, created INTEGER NOT NULL, syn INTEGER NOT NULL DEFAULT 0);
  CREATE UNIQUE INDEX IF NOT EXISTS items_fuid ON items(fuid);
  CREATE INDEX IF NOT EXISTS items_folder ON items(folder, removed, hidden, ord);
  CREATE INDEX IF NOT EXISTS items_src ON items(src, created);
  CREATE INDEX IF NOT EXISTS items_created ON items(removed, hidden, created);
  CREATE INDEX IF NOT EXISTS items_rc ON items(removed, created);
  CREATE INDEX IF NOT EXISTS items_smsg ON items(schat, smsg);
  CREATE INDEX IF NOT EXISTS items_kdur ON items(kind, dur);
  CREATE VIRTUAL TABLE IF NOT EXISTS items_fts USING fts5(title, content='items', content_rowid='rowid', tokenize="unicode61 remove_diacritics 2");
  CREATE TRIGGER IF NOT EXISTS items_ai AFTER INSERT ON items BEGIN INSERT INTO items_fts(rowid,title) VALUES (new.rowid,new.title); END;
  CREATE TRIGGER IF NOT EXISTS items_ad AFTER DELETE ON items BEGIN INSERT INTO items_fts(items_fts,rowid,title) VALUES('delete',old.rowid,old.title); END;
  CREATE TRIGGER IF NOT EXISTS items_au AFTER UPDATE OF title ON items BEGIN
    INSERT INTO items_fts(items_fts,rowid,title) VALUES('delete',old.rowid,old.title);
    INSERT INTO items_fts(rowid,title) VALUES (new.rowid,new.title); END;
  CREATE TABLE IF NOT EXISTS sources(
    chat TEXT PRIMARY KEY, title TEXT, type TEXT, status TEXT NOT NULL, added_by INTEGER, added INTEGER,
    map TEXT, inbox TEXT, last_msg INTEGER NOT NULL DEFAULT 0, imp TEXT, note TEXT, seen INTEGER);
  CREATE TABLE IF NOT EXISTS known_chats(chat TEXT PRIMARY KEY, title TEXT, type TEXT, status TEXT, by INTEGER, at INTEGER);
  CREATE TABLE IF NOT EXISTS queue(
    id INTEGER PRIMARY KEY AUTOINCREMENT, chat TEXT NOT NULL, msg INTEGER NOT NULL, payload TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'q', tries INTEGER NOT NULL DEFAULT 0, next_at INTEGER NOT NULL DEFAULT 0, err TEXT, created INTEGER);
  CREATE UNIQUE INDEX IF NOT EXISTS queue_cm ON queue(chat, msg);
  CREATE INDEX IF NOT EXISTS queue_state ON queue(state, next_at, id);
  CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER, what TEXT);
  `);
  try { db.exec('ALTER TABLE items ADD COLUMN descr TEXT'); } catch {}
  try { db.exec('ALTER TABLE nodes ADD COLUMN hub TEXT'); } catch {} // hub id of a ROOT course; NULL = 'bwa' (Dec 6 2026)
  try { db.exec('ALTER TABLE sources ADD COLUMN teacher TEXT'); } catch {} // teacher slot label (Dec 6 2026)
  try { db.exec('ALTER TABLE items ADD COLUMN seq INTEGER'); } catch {} // hidden caption order number (Nov 3 2026)
  try { db.exec('ALTER TABLE nodes ADD COLUMN acode TEXT'); } catch {} // admin-only course code (e.g. "SSC CGL #184"); never in public output (Nov 12 2026)
  // duplicate log (Nov 1 2026): kind 'skip' = never added on ingest, 'hide' = hidden by the cleanup scan (reversible)
  db.exec(`CREATE TABLE IF NOT EXISTS dups(id INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER NOT NULL, kind TEXT NOT NULL,
    item TEXT, orig TEXT, title TEXT, rule TEXT, chat TEXT, msg INTEGER, dur INTEGER, size INTEGER, undone INTEGER NOT NULL DEFAULT 0);
    CREATE INDEX IF NOT EXISTS dups_at ON dups(at);`);
  try { lastMutMs = Number(db.prepare("SELECT v FROM _sync_meta WHERE k='last_mut_ms'").get()?.v || 0) || 0; lastMutFlush = lastMutMs; } catch { /* fresh db */ }
  try { lastAppliedMs = Number(db.prepare("SELECT v FROM _sync_meta WHERE k='applied_ms'").get()?.v || 0) || 0; appliedKey = String(db.prepare("SELECT v FROM _sync_meta WHERE k='applied_key'").get()?.v || ''); } catch { /* fresh db */ }
}
function audit(what: string) {
  try {
    S('INSERT INTO audit(at,what) VALUES(?,?)').run(now(), what.slice(0, 300));
    S('DELETE FROM audit WHERE id < (SELECT max(id)-500 FROM audit)').run();
  } catch {}
}

// ---------- Telegram calls (server side only) ----------
let floodUntil = 0;
let simArr: any[] | null = null;
async function bot(method: string, body: any, opt: { local?: boolean } = {}): Promise<any> {
  const sim = simArr;
  if (sim && !/^(getChat|getChatMember|getMe)$/.test(method)) {
    sim.push({ method, ...body });
    if (method === 'copyMessage') return { ok: true, result: { message_id: 500000 + sim.length } };
    return { ok: true, result: { message_id: 900 + sim.length } };
  }
  const w = opt.local ? 0 : floodUntil - now();
  if (w > 0) await new Promise((r) => setTimeout(r, Math.min(w, 60000)));
  try {
    const r = await fetch(`${D.apiRoot}/bot${D.token()}/${method}`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body),
    });
    const j: any = await r.json();
    if (!j.ok && j.error_code === 429 && !opt.local) {
      const ra = Number(j.parameters?.retry_after || 5);
      floodUntil = now() + ra * 1000 + 300;
    }
    return j;
  } catch (e: any) {
    return { ok: false, description: String(e?.message || e) };
  }
}
async function dm(text: string, markup?: any) {
  for (const id of D.ownerIds()) {
    await bot('sendMessage', { chat_id: id, text, parse_mode: 'HTML', disable_web_page_preview: true, ...(markup ? { reply_markup: markup } : {}) });
    break; // primary owner only
  }
}
const esc = (s: any) => String(s ?? '').replace(/[&<>]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;' } as any)[c]);

// ---------- text sanitising (no Telegram traces in public titles) ----------
export function cleanTitle(s: string): string {
  let t = stripOrderNo(String(s || ''));
  t = t.replace(/https?:\/\/\S+/gi, ' ').replace(/\b(?:t|telegram)\.(?:me|dog)\/\S*/gi, ' ');
  t = t.replace(/(^|\s)@[A-Za-z0-9_]{3,}/g, ' ').replace(/#\w+/g, ' ');
  t = t.replace(/\btele\s*gram\b/gi, ' ').replace(/\btg\b/gi, ' ');
  t = t.replace(/[\u200b-\u200f\u2060]/g, '').replace(/\s+/g, ' ').trim();
  return t.slice(0, 160);
}
// ---------- hidden per-video ORDER NUMBER (Aarav Nov 2–3 2026, task bdd9a11a) ----------
// A caption line "#005/1000" (also "#5", "# 005 / 1000", "＃005/1000") = this video's place in its course.
// The number is NEVER shown on the site; items sort by it (ascending) inside their folder; items without one follow.
export const ORDER_LINE_RE = /^[#＃]\s*(\d{1,7})\s*(?:\/\s*(\d{1,7}))?\s*$/;
const ORDER_ANY_RE = /[#＃]\s*\d{1,7}(?:\s*\/\s*\d{1,7})?/g;
export function stripOrderNo(s: string): string {
  return String(s ?? '').replace(ORDER_ANY_RE, ' ').replace(/[ \t]{2,}/g, ' ').trim();
}
export function parseOrderLine(l: string): { seq: number; total?: number } | null {
  const m = String(l || '').trim().match(ORDER_LINE_RE);
  if (!m) return null;
  return m[2] ? { seq: Number(m[1]), total: Number(m[2]) } : { seq: Number(m[1]) };
}
export function parseCaption(cap: string) {
  const out: any = {};
  const lines = String(cap || '').split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
  const free: string[] = [];
  for (const l of lines) {
    const on = parseOrderLine(l);
    if (on) { out.seq = on.seq; if (on.total != null) out.total = on.total; continue; } // last one wins
    const m = l.match(/^(course|subject|topic|folder|title|chapter)\s*[:：\-–]\s*(.+)$/i);
    if (m) {
      const k = m[1].toLowerCase();
      out[k === 'folder' || k === 'chapter' ? 'topic' : k] = cleanTitle(m[2]);
    } else free.push(l);
  }
  if (out.seq == null) {
    // forgiving: "#005/1000" written at the end of another line (only the full "#N/T" form, never a bare "#5" inside text)
    for (const l of lines) {
      const m = l.match(/[#＃]\s*(\d{1,7})\s*\/\s*(\d{1,7})\s*$/);
      if (m) { out.seq = Number(m[1]); out.total = Number(m[2]); }
    }
  }
  if (!out.title) {
    for (const l of free) { const c = cleanTitle(l); if (c && c.length >= 2) { out.title = c; break; } }
  }
  return out;
}
// Re-number one folder: numbered items by their caption number (ties keep their current order), then the rest in
// their current order. Folders with no numbered item are never touched.
function resortFolder(folder: string | null): boolean {
  if (!folder) return false;
  const rows = S('SELECT id, ord, seq FROM items WHERE folder=? ORDER BY ord, created, rowid').all(folder) as any[];
  if (!rows.some((r) => r.seq != null)) return false;
  const num = rows.filter((r) => r.seq != null).map((r, i) => ({ r, i })).sort((a, b) => a.r.seq - b.r.seq || a.i - b.i).map((x) => x.r);
  const rest = rows.filter((r) => r.seq == null);
  let changed = false;
  [...num, ...rest].forEach((r, k) => { if (Number(r.ord) !== k + 1) { S('UPDATE items SET ord=? WHERE id=?').run(k + 1, r.id); changed = true; } });
  if (changed) touch();
  return changed;
}
// One-time (per server data dir): read the captions already saved in the ingest queue and give old items their number.
// Touches only the seq/ord columns (and a title that still shows a leftover order token); never video bytes.
function backfillSeq() {
  if (kvGet('seqBackfill1')) return;
  const rows = S("SELECT chat, msg, payload FROM queue WHERE state='done'").all() as any[];
  let withNo = 0, set = 0, titles = 0;
  const folders = new Set<string>();
  const before: any[] = [];
  for (const r of rows) {
    let p: any;
    try { p = JSON.parse(r.payload); } catch { continue; }
    const c = parseCaption(p.caption || '');
    if (c.seq == null) continue;
    withNo++;
    const it = S('SELECT id, folder, seq, ord, title FROM items WHERE src=? AND srcmsg=?').get(String(r.chat), Number(r.msg)) as any;
    if (!it || it.seq != null) continue;
    S('UPDATE items SET seq=? WHERE id=?').run(c.seq, it.id);
    set++;
    if (it.folder) folders.add(it.folder);
    if (/[#＃]\s*\d|(^|\s)\/\s*\d{1,7}(\s|$)/.test(String(it.title)) && c.title) { S('UPDATE items SET title=? WHERE id=?').run(c.title, it.id); titles++; }
  }
  for (const f of folders) for (const x of S('SELECT id, ord FROM items WHERE folder=?').all(f) as any[]) before.push([x.id, x.ord]);
  let resorted = 0;
  for (const f of folders) if (resortFolder(f)) resorted++;
  kvSet('seqBackfill1', { at: now(), scanned: rows.length, withNo, set, titles, folders: folders.size, resorted, before });
  if (set || titles) touch();
  console.log(`[pp2] order-number backfill: ${rows.length} saved captions, ${withNo} with a number, ${set} items set, ${titles} titles cleaned, ${resorted} folders re-sorted`);
}
// A source post's caption was EDITED (e.g. the order number added later): update only that item's number + its folder order.
function onEditedPost(m: any) {
  if (!m?.chat) return;
  const chat = String(m.chat.id), msg = Number(m.message_id);
  const qrow = S('SELECT id, payload FROM queue WHERE chat=? AND msg=?').get(chat, msg) as any;
  if (qrow) {
    try { const p = JSON.parse(qrow.payload); p.caption = m.caption || ''; S('UPDATE queue SET payload=? WHERE id=?').run(JSON.stringify(p), qrow.id); } catch {}
  }
  const it = S('SELECT id, folder, seq FROM items WHERE src=? AND srcmsg=?').get(chat, msg) as any;
  if (!it) return;
  const c = parseCaption(m.caption || '');
  const seq = c.seq == null ? null : c.seq;
  if ((it.seq ?? null) === seq) return;
  S('UPDATE items SET seq=? WHERE id=?').run(seq, it.id);
  if (seq == null) touch(); else resortFolder(it.folder) || touch();
  audit(`order no ${it.id} ${it.seq ?? '-'} → ${seq ?? '-'} (caption edit ${chat}:${msg})`);
}

// ---------- tree ----------
function nodeKids(parent: string | null) {
  return parent === null
    ? S('SELECT * FROM nodes WHERE parent IS NULL ORDER BY ord, created').all()
    : S('SELECT * FROM nodes WHERE parent=? ORDER BY ord, created').all(parent);
}
function getNode(id: string) { return S('SELECT * FROM nodes WHERE id=?').get(id); }
const KIND_BY_DEPTH = ['course', 'subject', 'folder'];
function createNode(parent: string | null, name: string, extra: any = {}) {
  name = String(name || '').trim().slice(0, 120);
  if (!name) throw new Error('Naam khaali hai');
  let kind = 'course';
  if (parent) {
    const p = getNode(parent);
    if (!p) throw new Error('Parent nahi mila');
    if (p.kind === 'folder') throw new Error('Folder ke andar sirf videos');
    kind = p.kind === 'course' ? 'subject' : 'folder';
  }
  const mx: any = parent === null ? S('SELECT max(ord) m FROM nodes WHERE parent IS NULL').get() : S('SELECT max(ord) m FROM nodes WHERE parent=?').get(parent);
  const id = rid(kind[0]);
  S('INSERT INTO nodes(id,kind,parent,name,ord,hidden,banner,color,code,sys,created) VALUES(?,?,?,?,?,?,?,?,?,?,?)').run(
    id, kind, parent, name, (mx?.m ?? 0) + 1, extra.hidden ? 1 : 0, extra.banner || null, extra.color || null, extra.code || null, extra.sys || null, now()
  );
  touch();
  return id;
}
function findChild(parent: string | null, name: string) {
  const n = String(name).trim().toLowerCase();
  return nodeKids(parent).find((x: any) => String(x.name).trim().toLowerCase() === n);
}
function ensurePath(names: string[], under: string | null = null): string {
  // names: [course?, subject?, folder?] relative to `under`
  let cur = under;
  for (const nm of names) {
    const ex = findChild(cur, nm);
    cur = ex ? ex.id : createNode(cur, nm);
  }
  return cur as string;
}
function folderUnder(id: string): string {
  // a course/subject → its default "Videos" folder (created on demand)
  const n = getNode(id);
  if (!n) throw new Error('target missing');
  if (n.kind === 'folder') return n.id;
  if (n.kind === 'subject') return ensurePath(['Videos'], n.id);
  return ensurePath(['General', 'Videos'], n.id);
}
function pathOf(id: string | null) {
  const out: any[] = [];
  let cur = id;
  for (let i = 0; cur && i < 5; i++) {
    const n = getNode(cur);
    if (!n) break;
    out.unshift(n);
    cur = n.parent;
  }
  return out;
}
// ---------- duplicate detection (Nov 1 2026, task f44fcbaa) ----------
// Same course + same kind, and either
//   A) same normalised title AND duration within ±3 s, or
//   B) duration within ±1 s AND file size within ±0.1 % (≈ the same file re-uploaded under another name).
// (B was asked as ±1 % size; on the live catalog ±1 % matched two DIFFERENT daily lectures of identical length,
//  so it is kept at ±0.1 %.)
export function normTitle(t: string): string {
  let x = String(t || '').toLowerCase().normalize('NFC').trim();
  x = x.replace(/\.(mp4|mkv|avi|mov|webm|m4v|3gp|pdf|ts|flv|wmv)$/i, '');
  x = x.replace(/[^\p{L}\p{M}\p{N}]+/gu, ' ');
  return x.replace(/\s+/g, ' ').trim();
}
export const DUP_TITLE_SEC = 3, DUP_SIZE_SEC = 1, DUP_SIZE_FRAC = 0.001, DUP_SIZE_MIN_DUR = 60;
export function dupRule(a: { t: string; dur: number; size: number }, b: { t: string; dur: number; size: number }): string | null {
  const da = Number(a.dur) || 0, dbb = Number(b.dur) || 0;
  if (da <= 0 || dbb <= 0) return null;
  const na = normTitle(a.t), nb = normTitle(b.t);
  if (na && na === nb && Math.abs(da - dbb) <= DUP_TITLE_SEC) return 'title+length';
  const sa = Number(a.size) || 0, sb = Number(b.size) || 0;
  if (Math.abs(da - dbb) <= DUP_SIZE_SEC && Math.min(da, dbb) >= DUP_SIZE_MIN_DUR && sa > 0 && sb > 0 && Math.abs(sa - sb) <= DUP_SIZE_FRAC * Math.max(sa, sb)) return 'length+size';
  return null;
}
function courseOf(folder: string | null): string {
  const p = pathOf(folder);
  return p.length ? p[0].id : '';
}
function dupAutoOn() { return siteCfg().dupAuto !== false; }
// an existing visible item in the same course that this new one duplicates
function findDupFor(kind: string, title: string, dur: number, size: number, folder: string, exclude = ''): { orig: any; rule: string } | null {
  if (!(dur > 0)) return null;
  const course = courseOf(folder);
  if (!course) return null;
  const rows = S('SELECT id,title,dur,size,folder,created FROM items WHERE removed=0 AND hidden=0 AND kind=? AND dur BETWEEN ? AND ? ORDER BY created').all(kind, dur - DUP_TITLE_SEC, dur + DUP_TITLE_SEC);
  for (const r of rows as any[]) {
    if (r.id === exclude) continue;
    const rule = dupRule({ t: title, dur, size }, { t: r.title, dur: r.dur, size: r.size });
    if (rule && courseOf(r.folder) === course) return { orig: r, rule };
  }
  return null;
}
// scan the visible catalog: oldest copy stays, every newer copy is listed
export function dupScan(): any[] {
  const rows = S('SELECT id,kind,title,dur,size,folder,created FROM items WHERE removed=0 AND hidden=0 AND dur>0 ORDER BY created, rowid').all() as any[];
  const kept = new Map<string, any[]>(); // course|kind → kept rows
  const out: any[] = [];
  const cc = new Map<string, string>();
  const co = (f: string) => { if (!cc.has(f)) cc.set(f, courseOf(f)); return cc.get(f) as string; };
  for (const r of rows) {
    const key = co(r.folder) + '|' + r.kind;
    const arr = kept.get(key) || [];
    let hit: any = null, rule: string | null = null;
    for (const k of arr) {
      if (Math.abs(k.dur - r.dur) > DUP_TITLE_SEC) continue;
      rule = dupRule({ t: r.title, dur: r.dur, size: r.size }, { t: k.title, dur: k.dur, size: k.size });
      if (rule) { hit = k; break; }
    }
    if (hit) {
      const where = (id: string) => pathOf(id).map((n: any) => n.name).join(' › ');
      out.push({ id: r.id, t: r.title, d: fmtDur(r.dur), size: r.size, at: r.created, where: where(r.folder),
        orig: { id: hit.id, t: hit.title, d: fmtDur(hit.dur), size: hit.size, at: hit.created, where: where(hit.folder) }, rule });
    } else { arr.push(r); kept.set(key, arr); }
  }
  return out;
}
function dupLog(kind: string, o: any) {
  try {
    S('INSERT INTO dups(at,kind,item,orig,title,rule,chat,msg,dur,size) VALUES(?,?,?,?,?,?,?,?,?,?)').run(
      now(), kind, o.item || null, o.orig || null, String(o.title || '').slice(0, 200), o.rule || '', o.chat || null, o.msg ?? null, o.dur || 0, o.size || 0);
    S('DELETE FROM dups WHERE id < (SELECT max(id)-5000 FROM dups)').run();
  } catch (e) { console.error('[pp2] dupLog', e); }
}
function nodeVisible(id: string | null): boolean {
  return pathOf(id).every((n: any) => !n.hidden) && pathOf(id).length > 0;
}
function inboxFor(src: any): string {
  if (src.inbox && getNode(src.inbox)) return src.inbox;
  let course = S("SELECT id FROM nodes WHERE sys='inbox'").get();
  const cid = course ? course.id : createNode(null, '🆕 New Videos', { sys: 'inbox' });
  const n = (S('SELECT count(*) c FROM nodes WHERE parent=?').get(cid)?.c || 0) + 1;
  const sid = createNode(cid, `Collection ${n}`);
  const fid = createNode(sid, 'Videos');
  S('UPDATE sources SET inbox=? WHERE chat=?').run(fid, src.chat);
  return fid;
}

// ---------- counts ----------
function folderCounts(): Map<string, number> {
  return cached('fc', () => {
    const m = new Map<string, number>();
    for (const r of S('SELECT folder f, count(*) c FROM items WHERE removed=0 AND hidden=0 AND folder IS NOT NULL GROUP BY folder').all()) m.set(r.f, r.c);
    return m;
  });
}
function countUnder(id: string): number {
  const fc = folderCounts();
  const n = getNode(id);
  if (!n) return 0;
  if (n.kind === 'folder') return fc.get(id) || 0;
  let s = 0;
  for (const k of nodeKids(id)) if (!k.hidden) s += countUnder(k.id);
  return s;
}
function adminCountUnder(id: string): number {
  const all = cached('afc', () => {
    const m = new Map<string, number>();
    for (const r of S('SELECT folder f, count(*) c FROM items WHERE removed=0 AND folder IS NOT NULL GROUP BY folder').all()) m.set(r.f, r.c);
    return m;
  });
  const n = getNode(id);
  if (!n) return 0;
  if (n.kind === 'folder') return all.get(id) || 0;
  let s = 0;
  for (const k of nodeKids(id)) s += adminCountUnder(k.id);
  return s;
}

// ---------- ingestion ----------
// One de-dupe key per FILE for both paths: the Bot API file_id carries the document id (the same file
// copied/forwarded anywhere keeps it), and MTProto history gives the same document id directly.
function rleDecode(b: Buffer): Buffer {
  const out: number[] = [];
  for (let i = 0; i < b.length; i++) {
    if (b[i] === 0 && i + 1 < b.length) { for (let k = 0; k < b[i + 1]; k++) out.push(0); i++; }
    else out.push(b[i]);
  }
  return Buffer.from(out);
}
export function docKey(fileId: string, fuid: string): string {
  try {
    const b = rleDecode(Buffer.from(String(fileId), 'base64url'));
    const t = b.readInt32LE(0);
    let off = 8;
    if (t & (1 << 25)) {
      let len = b[off], hdr = 1;
      if (len >= 254) { len = b[off + 1] | (b[off + 2] << 8) | (b[off + 3] << 16); hdr = 4; }
      off += Math.ceil((hdr + len) / 4) * 4;
    }
    if (t & (1 << 24)) throw new Error('web');
    const id = b.readBigInt64LE(off);
    if (id !== 0n) return 'd' + id.toString();
  } catch {}
  return 'u' + String(fuid || '');
}
function mediaOf(m: any) {
  if (!m || m.has_protected_content || m.chat?.has_protected_content) return null;
  if (m.video) {
    const v = m.video;
    return { kind: 'v', fuid: docKey(v.file_id, v.file_unique_id), fid: v.file_id, size: v.file_size || 0, mime: v.mime_type || 'video/mp4', dur: v.duration || 0, w: v.width || 0, h: v.height || 0, fname: v.file_name || '', thumb: v.thumbnail?.file_id || v.thumb?.file_id || null };
  }
  if (m.document) {
    const d = m.document;
    const mime = String(d.mime_type || '').toLowerCase();
    const fn = String(d.file_name || '').toLowerCase();
    const ts = /\.(ts|m2ts)$/.test(fn) || /^(video\/mp2t|application\/mp2t)$/.test(mime);
    const isVid = mime.startsWith('video/') || ts || /\.(mp4|mkv|mov|webm|m4v|avi|flv|3gp|ogv|mpeg|mpg)$/.test(fn);
    const isPdf = mime === 'application/pdf' || fn.endsWith('.pdf');
    if (!isVid && !isPdf) return null;
    return { kind: isPdf ? 'p' : 'v', fuid: docKey(d.file_id, d.file_unique_id), fid: d.file_id, size: d.file_size || 0, mime: isPdf ? 'application/pdf' : ts ? 'video/mp2t' : mime.startsWith('video/') ? mime : 'video/mp4', dur: 0, w: 0, h: 0, fname: d.file_name || '', thumb: d.thumbnail?.file_id || d.thumb?.file_id || null };
  }
  return null;
}
function enqueue(chat: string, msg: number, media: any, caption: string, hist = false) {
  try {
    S('INSERT OR IGNORE INTO queue(chat,msg,payload,state,created) VALUES(?,?,?,?,?)').run(chat, msg, JSON.stringify({ ...media, caption: caption || '', ...(hist ? { hist: 1 } : {}) }), 'q', now());
  } catch {}
  kick();
}
let working = false;
let kickTimer: any = null;
function kick() {
  if (kickTimer) return;
  kickTimer = setTimeout(() => { kickTimer = null; work().catch((e) => console.error('[pp2] work', e)); }, 50);
}
const stats = { done: 0, dup: 0, err: 0, lastErr: '', lastAt: 0 };
async function work() {
  if (working) return;
  working = true;
  try {
    for (let guard = 0; guard < 5000; guard++) {
      const row = S("SELECT * FROM queue WHERE state='q' AND next_at<=? ORDER BY id LIMIT 1").get(now());
      if (!row) break;
      await processRow(row);
      if (guard % 50 === 49) await new Promise((r) => setImmediate(r)); // keep the event loop free during big imports
    }
  } finally {
    working = false;
  }
  // more rows waiting after a long run (big import): continue right away instead of waiting for the 5 s timer
  try { if (S("SELECT 1 FROM queue WHERE state='q' AND next_at<=? LIMIT 1").get(now())) kick(); } catch {}
}
async function processRow(row: any) {
  const p = JSON.parse(row.payload);
  const prev: any = p.fuid ? S('SELECT id,removed FROM items WHERE fuid=?').get(p.fuid) : null;
  // same FILE posted again live after it was removed from the site (cleanup) → bring that row back at the new place
  const revive = !!(prev && prev.removed && !p.hist);
  if (prev && !revive) {
    S("UPDATE queue SET state='dup' WHERE id=?").run(row.id);
    stats.dup++;
    return;
  }
  const src = S('SELECT * FROM sources WHERE chat=?').get(String(row.chat));
  const cap = parseCaption(p.caption || '');
  let folder: string;
  try {
    if (!cap.course && p.inplace && !(src?.map && getNode(src.map))) {
      // history import without a caption structure: group by the channel's own order: "<channel> > Imported YYYY-MM > Videos"
      const dt = new Date((Number(p.dt) || 0) * 1000), ym = Number(p.dt) ? `${dt.getUTCFullYear()}-${String(dt.getUTCMonth() + 1).padStart(2, '0')}` : 'older';
      folder = ensurePath([cleanTitle(String(p.ct || src?.title || 'Channel backup')) || 'Channel backup', `Imported ${ym}`, 'Videos']);
    } else if (cap.course && !hubLocked(src)) folder = folderUnder(ensurePath([cap.course, cap.subject || 'General', cap.topic || 'Videos']));
    else if (src?.map && getNode(src.map)) {
      const mapped = getNode(src.map);
      if (mapped.kind === 'course' && (cap.subject || cap.topic)) folder = ensurePath([cap.subject || 'General', cap.topic || 'Videos'], mapped.id);
      else if (mapped.kind === 'subject' && cap.topic) folder = ensurePath([cap.topic], mapped.id);
      else folder = folderUnder(mapped.id);
    } else folder = src ? inboxFor(src) : inboxFor({ chat: String(row.chat) });
  } catch {
    folder = inboxFor(src || { chat: String(row.chat) });
  }
  let title = cap.title || cleanTitle(String(p.fname || '').replace(/\.[a-z0-9]{2,4}$/i, '').replace(/[_]+/g, ' '));
  if (!title) title = (p.kind === 'p' ? 'PDF ' : 'Video ') + new Date().toISOString().slice(0, 10);
  // duplicate of something already on the site (same course)? → never added, nothing copied, no status post
  if (dupAutoOn() && !p.noDup && !p.inplace) {
    const hit = findDupFor(p.kind === 'p' ? 'p' : 'v', title, Number(p.dur) || 0, Number(p.size) || 0, folder);
    if (hit) {
      S("UPDATE queue SET state='dup', err=? WHERE id=?").run(`same as ${hit.orig.id} (${hit.rule})`, row.id);
      stats.dup++;
      dupLog('skip', { orig: hit.orig.id, title, rule: hit.rule, chat: String(row.chat), msg: Number(row.msg), dur: p.dur, size: p.size });
      audit(`dup skip ${row.chat}:${row.msg} = ${hit.orig.id} (${hit.rule})`);
      return;
    }
  }
  if (revive) {
    // the old row points at a post that may be gone: drop it and add this new post fresh (new place, new message)
    S('DELETE FROM items WHERE id=?').run(prev.id);
    audit(`re-upload of removed ${prev.id} from ${row.chat}:${row.msg}`);
  }
  const storage = String(D.storageChat());
  let schat = p.inplace ? String(row.chat) : storage, smsg = Number(row.msg);
  if (p.stg && !p.inplace) { smsg = Number(p.stg); schat = storage; } // a bot already copied it into storage: no second copy
  else if (String(row.chat) !== storage && !p.inplace) { // in-place (history import) videos stay at their own post: no copy
    const r = await bot('copyMessage', { chat_id: storage, from_chat_id: row.chat, message_id: row.msg, disable_notification: true });
    if (!r.ok) {
      const tries = row.tries + 1;
      if (r.error_code === 429) {
        S('UPDATE queue SET next_at=? WHERE id=?').run(floodUntil, row.id);
        return;
      }
      const final = tries >= 5 || /not found|can't be copied|protected|CHAT_FORWARDS_RESTRICTED/i.test(String(r.description));
      S('UPDATE queue SET tries=?, next_at=?, err=?, state=? WHERE id=?').run(tries, now() + 30000 * tries, String(r.description || '').slice(0, 200), final ? 'err' : 'q', row.id);
      stats.err++; stats.lastErr = String(r.description || ''); stats.lastAt = now();
      return;
    }
    smsg = Number(r.result.message_id);
    await new Promise((ok) => setTimeout(ok, 1100)); // ≤ ~1 copy/s into the storage channel
  }
  const mx: any = S('SELECT max(ord) m FROM items WHERE folder=?').get(folder);
  const id = rid(p.kind === 'p' ? 'p' : 'v');
  try {
    S(`INSERT INTO items(id,kind,folder,ord,title,dur,size,mime,w,h,fuid,fid,thumb,schat,smsg,src,srcmsg,created,seq)
       VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`).run(
      id, p.kind, folder, (mx?.m ?? 0) + 1, title, p.dur || 0, p.size || 0, p.mime || '', p.w || 0, p.h || 0, p.fuid, p.fid || '', p.thumb || null,
      schat, smsg, String(row.chat), Number(row.msg), now(), cap.seq == null ? null : cap.seq
    );
  } catch (e: any) {
    if (/UNIQUE/i.test(String(e?.message))) { S("UPDATE queue SET state='dup' WHERE id=?").run(row.id); stats.dup++; return; }
    throw e;
  }
  S("UPDATE queue SET state='done', err=NULL WHERE id=?").run(row.id);
  stats.done++;
  if (cap.seq != null) resortFolder(folder);
  touch();
  try { statusAdd(String(row.chat), p, folder, Number(row.msg)); } catch (e) { console.error('[pp2] status add', e); }
}

// ---------- "secret agent" status line in the SOURCE chat (plain text, silent, no buttons/links) ----------
// One short reply per ingested post; bursts are summarised: at most one status per STATUS_GAP per chat.
// History imports, duplicates, errors, private chats and the storage channel never get a status.
const STATUS_GAP = 30000;   // ≥30 s between two status posts in one chat
const STATUS_QUIET = 2500;  // wait this long after the last ingest before posting (lets a burst collapse)
type StCtx = { buf: Map<string, { items: any[]; first: number; last: number }>; last: Map<string, number>; mute: Map<string, number>; clock: () => number };
const stReal: StCtx = { buf: new Map(), last: new Map(), mute: new Map(), clock: now };
let stCtx: StCtx = stReal;
function safeLabelPart(s: string) {
  return String(s || '')
    .replace(/https?:\/\/\S+/gi, '')
    .replace(/\bt\.me\/\S*/gi, '')
    .replace(/@[A-Za-z0-9_]{3,}/g, '')
    .replace(/\b[a-z0-9-]+\.(?:com|in|me|org|net|io|app|bot|site|xyz|co|link)\b\S*/gi, '')
    .replace(/telegram/gi, '')
    .replace(/[\r\n]+/g, ' ')
    .replace(/\s{2,}/g, ' ')
    .trim()
    .slice(0, 60) || '…';
}
function statusLabel(folder: string) {
  const p = pathOf(folder);
  if (!p.length) return '🆕 New Videos';
  if (p[0].sys === 'inbox') return '🆕 New Videos';
  return p.map((n: any) => safeLabelPart(n.name)).join(' › ');
}
// Silent by default: the bot never posts in a source/storage chat unless SRC_STATUS=1 is set on purpose.
function statusOn() { return String(process.env.SRC_STATUS || '') === '1' && siteCfg().srcStatus === true; }
function statusAdd(chat: string, p: any, folder: string, msg: number) {
  if (p.hist) return;                                   // history import: silent in the source chat
  if (!chat || chat === String(D.storageChat())) return; // never in the storage channel
  if (!chat.startsWith('-')) return;                    // private chat (bot inbox): no status
  if (!statusOn()) return;
  const t = stCtx.clock();
  const b = stCtx.buf.get(chat) || { items: [], first: t, last: t };
  b.items.push({ k: p.kind === 'p' ? 'p' : 'v', label: statusLabel(folder), msg });
  b.last = t;
  stCtx.buf.set(chat, b);
}
export function statusText(items: any[]): string {
  const v = items.filter((x) => x.k !== 'p').length, pd = items.length - v;
  const labels = new Map<string, number>();
  for (const x of items) labels.set(x.label, (labels.get(x.label) || 0) + 1);
  if (items.length === 1) return `${v ? '✅ Video added' : '📄 PDF added'}: ${items[0].label}`;
  const head = v && pd ? `✅ ${v} video${v > 1 ? 's' : ''} + ${pd} PDF${pd > 1 ? 's' : ''} added`
    : v ? `✅ ${v} videos added` : `📄 ${pd} PDFs added`;
  if (labels.size === 1) return `${head}: ${items[0].label}`;
  const rows = [...labels.entries()].sort((a, b) => b[1] - a[1]);
  const shown = rows.slice(0, 6).map(([l, n]) => `▸ ${l} (${n})`);
  if (rows.length > 6) shown.push(`▸ +${rows.length - 6} aur folder`);
  return `${head}:\n${shown.join('\n')}`;
}
const statusBusy = new Set<StCtx>();
async function statusTick(force = false, ctx: StCtx = stReal) {
  if (statusBusy.has(ctx)) return;
  statusBusy.add(ctx);
  try {
    for (const [chat, b] of [...ctx.buf.entries()]) {
      const t = ctx.clock();
      if (!b.items.length) { ctx.buf.delete(chat); continue; }
      if (!statusOn()) { ctx.buf.delete(chat); continue; }
      if ((ctx.mute.get(chat) || 0) > t) { ctx.buf.delete(chat); continue; }
      if (t < (ctx.last.get(chat) || 0) + STATUS_GAP) continue;
      if (!force) {
        if (t - b.last < STATUS_QUIET) continue;
        const queued = S("SELECT count(*) c FROM queue WHERE chat=? AND state='q'").get(chat).c;
        if (queued && t - b.first < STATUS_GAP) continue; // more of this burst still coming
      }
      ctx.buf.delete(chat);
      const body: any = { chat_id: chat, text: statusText(b.items), disable_notification: true, link_preview_options: { is_disabled: true } };
      if (b.items.length === 1) body.reply_parameters = { message_id: b.items[0].msg, allow_sending_without_reply: true };
      const r = await bot('sendMessage', body, { local: true });
      if (r.ok) { ctx.last.set(chat, t); continue; }
      if (r.error_code === 429) {
        // FloodWait: keep the batch, try again after retry_after
        const ra = Number(r.parameters?.retry_after || 30) * 1000;
        const again = ctx.buf.get(chat);
        if (again) { again.items.unshift(...b.items); again.first = Math.min(again.first, b.first); } else ctx.buf.set(chat, b);
        ctx.last.set(chat, t + ra - STATUS_GAP + 500);
        continue;
      }
      // no right to post here (channel without post rights, muted group…) → stay quiet for an hour
      ctx.mute.set(chat, t + 3600000);
      console.error('[pp2] status post failed', chat, r.description);
    }
  } finally {
    statusBusy.delete(ctx);
  }
}

// ---------- sources ----------
function isOwner(id: any) { return D.ownerIds().has(Number(id)); }
function noteChat(chat: any, status?: string, by?: number) {
  const id = String(chat.id);
  const title = String(chat.title || chat.username || chat.first_name || id);
  S(`INSERT INTO known_chats(chat,title,type,status,by,at) VALUES(?,?,?,?,?,?)
     ON CONFLICT(chat) DO UPDATE SET title=excluded.title, type=excluded.type, status=COALESCE(excluded.status, known_chats.status), by=COALESCE(excluded.by, known_chats.by), at=excluded.at`).run(
    id, title, String(chat.type || ''), status || null, by || null, now()
  );
}
function addSource(chat: any, by: number, status = 'on') {
  const id = String(chat.id);
  const ex = S('SELECT * FROM sources WHERE chat=?').get(id);
  if (ex) {
    S('UPDATE sources SET status=?, title=?, type=? WHERE chat=?').run(status, String(chat.title || ex.title), String(chat.type || ex.type), id);
  } else {
    S('INSERT INTO sources(chat,title,type,status,added_by,added) VALUES(?,?,?,?,?,?)').run(id, String(chat.title || chat.username || id), String(chat.type || ''), status, by, now());
  }
  touch();
  return !ex || ex.status !== 'on';
}
/** MASTER BACKUP channel(s): ids in MASTER_BACKUP_CHATS, ids saved from the admin panel, or a channel titled "master backup".
 *  When the bot (owner-added) is in one, its whole history is listed in place on the site. */
function isMasterBackup(chat: any): boolean {
  const id = String(chat?.id ?? chat);
  const ids = String(process.env.MASTER_BACKUP_CHATS || '').split(/[,\s]+/).filter(Boolean).concat((kvGet('master_backup', []) || []).map(String));
  if (ids.includes(id)) return true;
  return typeof chat === 'object' && /master\s*[-_]?\s*back\s*up/i.test(String(chat?.title || ''));
}
function startMasterImport(chat: any, by: number): string {
  const id = String(chat.id);
  if (id !== String(D.storageChat())) addSource(chat, by, 'on'); // new posts of the backup channel are listed live as well
  const ids: string[] = (kvGet('master_backup', []) || []).map(String);
  if (!ids.includes(id)) { ids.push(id); kvSet('master_backup', ids); }
  return userbotSystem?.startImport(id, String(chat.title || '')) || 'History import is not available (userbot not configured).';
}
async function onMyChatMember(u: any) {
  const chat = u.chat, by = Number(u.from?.id || 0);
  const st = String(u.new_chat_member?.status || '');
  const active = st === 'administrator' || (st === 'member' && chat.type !== 'channel');
  noteChat(chat, active ? st : 'left', by);
  if (chat.type === 'private') return;
  if (active && chat.type !== 'private' && (isOwner(by) || String(process.env.MASTER_BACKUP_CHATS || '').split(/[,\s]+/).includes(String(chat.id))) && isMasterBackup(chat)) {
    const r = startMasterImport(chat, by);
    await dm(`📦 <b>${esc(chat.title)}</b> master backup hai. Poori purani history site pe list ho rahi hai (${esc(r)}). Progress: Admin → Sources.`);
    audit('master-backup ' + chat.id + ' ' + r);
    return;
  }
  if (String(chat.id) === String(D.storageChat())) return; // storage channel: storage only
  if (!active) {
    const ex = S('SELECT * FROM sources WHERE chat=?').get(String(chat.id));
    if (ex && ex.status === 'on') {
      S("UPDATE sources SET status='gone' WHERE chat=?").run(String(chat.id));
      await dm(`⚠️ Bot ko <b>${esc(chat.title)}</b> se hata diya gaya — wahan ki nayi videos ab nahi aayengi.`);
    }
    return;
  }
  if (!isOwner(by)) {
    const ex = S('SELECT * FROM sources WHERE chat=?').get(String(chat.id));
    if (!ex) S("INSERT INTO sources(chat,title,type,status,added_by,added) VALUES(?,?,?,'blocked',?,?)").run(String(chat.id), String(chat.title || ''), String(chat.type || ''), by, now());
    await dm(`🚫 Kisi anjaan (id ${by}) ne bot ko <b>${esc(chat.title)}</b> me add kiya. Ignore kar diya — wahan ki videos site pe nahi aayengi.\nAgar ye aapka hai: Admin panel → 📡 Sources → ON.`);
    audit('stranger-add ' + chat.id + ' by ' + by);
    return;
  }
  const old = S('SELECT status FROM sources WHERE chat=?').get(String(chat.id));
  const fresh = old?.status==='on' ? false : addSource(chat, by, 'pending');
  if (fresh) await dm(`📡 <b>${esc(chat.title)}</b> register ho gaya. Publish se pehle Admin → Sources mein permission confirm karke ON karo.`);
  audit('source-joined ' + chat.id);
}
async function onPost(m: any) {
  const chat = String(m.chat?.id);
  const src = S('SELECT * FROM sources WHERE chat=?').get(chat);
  if (Number(m.message_id) > 0) {
    if (src) S('UPDATE sources SET last_msg=max(last_msg,?), seen=? WHERE chat=?').run(Number(m.message_id), now(), chat);
    noteChat(m.chat);
  }
  const media = mediaOf(m);
  // a video posted straight into the storage channel/group is listed at once, with no reply of any kind
  if (!src && media && chat === String(D.storageChat())) { enqueue(chat, Number(m.message_id), media, m.caption || ''); return; }
  if (!src) {
    if (media && m.chat?.type !== 'private') {
      // bot was already in this chat before auto-detect existed: ask the owner once
      const kc = S('SELECT * FROM known_chats WHERE chat=?').get(chat);
      if (!kc || kc.status !== 'asked') {
        S("UPDATE known_chats SET status='asked' WHERE chat=?").run(chat);
        await dm(`📡 <b>${esc(m.chat.title)}</b> me nayi video aayi (bot wahan pehle se hai). Is chat ki videos site pe laun?`, {
          inline_keyboard: [[{ text: '✅ Haan, laao', callback_data: 'p2:on:' + chat }, { text: '🚫 Nahi', callback_data: 'p2:no:' + chat }]],
        });
      }
    }
    return;
  }
  if (src.status !== 'on' || !media) return;
  enqueue(chat, Number(m.message_id), media, m.caption || '');
}

// ---------- bot UI (owner) ----------
function statsLine() {
  const total = S('SELECT count(*) c FROM items WHERE removed=0').get().c;
  const today = S('SELECT count(*) c FROM items WHERE created>=?').get(now() - 86400000).c;
  const srcOn = S("SELECT count(*) c FROM sources WHERE status='on'").get().c;
  const queued = S("SELECT count(*) c FROM queue WHERE state='q'").get().c;
  return { total, today, srcOn, queued };
}
function card() {
  const s = statsLine();
  return {
    text:
      `📚 <b>Rojgar Bull</b>\n━━━━━━━━━━━━\n🎬 Site pe: <b>${s.total}</b> (24 ghante: +${s.today})\n📡 Sources ON: <b>${s.srcOn}</b>` +
      (s.queued ? `\n⏳ Line me: ${s.queued}` : '') +
      `\n━━━━━━━━━━━━\n➕ Naya channel/group: bot ko wahan <b>admin</b> banao — nayi videos apne-aap site pe aayengi.\n🛠️ Course / folder / videos: Admin panel.`,
    markup: {
      inline_keyboard: [
        [{ text: '🛠️ Admin Panel', url: D.adminUrl }],
        [{ text: '📡 Sources', callback_data: 'p2:src' }, { text: '🔄 Refresh', callback_data: 'p2:home' }],
      ],
    },
  };
}
function srcCard() {
  const rows = S("SELECT * FROM sources WHERE status IN ('on','off','gone','blocked') ORDER BY added").all();
  const lines = rows.map((r: any, i: number) => `${i + 1}. ${r.status === 'on' ? '🟢' : r.status === 'off' ? '⏸' : r.status === 'blocked' ? '🚫' : '⚪'} ${esc(r.title)} — ${S('SELECT count(*) c FROM items WHERE src=? AND removed=0').get(r.chat).c} videos`);
  const kb = rows.slice(0, 20).map((r: any, i: number) => [{ text: `${i + 1}. ${r.status === 'on' ? '⏸ Roko' : '▶️ Chalu'} — ${String(r.title).slice(0, 24)}`, callback_data: `p2:t:${r.chat}` }]);
  kb.push([{ text: '🔙 Back', callback_data: 'p2:home' }]);
  return { text: `📡 <b>Sources</b>\n${lines.join('\n') || 'Abhi koi source nahi. Bot ko kisi channel/group me admin banao.'}`, markup: { inline_keyboard: kb } };
}
// "/start", "/menu", "/start@ThisBot" → 'me'; "/start@OtherBot" → 'other'; anything else → null
function groupCmd(text: any): 'me' | 'other' | null {
  const mm = String(text || '').match(/^\/(start|menu)(?:@([A-Za-z0-9_]+))?(?:\s|$)/i);
  if (!mm) return null;
  if (!mm[2]) return 'me';
  const me = String((D.botUsername && D.botUsername()) || 'TeleStreamwork_bot').toLowerCase();
  return mm[2].toLowerCase() === me ? 'me' : 'other';
}
async function onMessage(m: any) {
  const from = Number(m.from?.id || 0);
  if (m.chat?.type !== 'private') {
    // Groups: the bot never speaks on its own. Only an OWNER's /start or /menu opens the panel here;
    // anyone else (or anonymous admins) → total silence.
    const cmd = groupCmd(m.text);
    if (cmd) {
      if (cmd === 'me' && isOwner(from)) {
        const c = card();
        await bot('sendMessage', { chat_id: m.chat.id, text: c.text, parse_mode: 'HTML', reply_markup: c.markup, disable_web_page_preview: true, disable_notification: true, reply_parameters: { message_id: m.message_id, allow_sending_without_reply: true } });
      }
      return;
    }
    return onPost(m);
  }
  if (!isOwner(from)) {
    await bot('sendMessage', { chat_id: m.chat.id, text: '⛔ Access Denied' });
    return;
  }
  const media = mediaOf(m);
  if (media) {
    // owner sends/forwards a video to the bot → it goes to the site (inbox "Bot")
    addSource({ id: m.chat.id, title: '📨 Bot inbox', type: 'private' }, from, 'on');
    enqueue(String(m.chat.id), Number(m.message_id), media, m.caption || '');
    await bot('sendMessage', { chat_id: m.chat.id, text: '✅ Mil gayi — site pe ja rahi hai.', reply_to_message_id: m.message_id });
    return;
  }
  const c = card();
  await bot('sendMessage', { chat_id: m.chat.id, text: c.text, parse_mode: 'HTML', reply_markup: c.markup, disable_web_page_preview: true });
}
async function onCallback(cq: any) {
  const from = Number(cq.from?.id || 0);
  const data = String(cq.data || '');
  const msg = cq.message;
  if (!isOwner(from)) {
    // private: tell them; group/channel: stay silent (just stop the spinner)
    if (msg?.chat?.type === 'private') await bot('answerCallbackQuery', { callback_query_id: cq.id, text: '⛔ Access Denied', show_alert: true });
    else await bot('answerCallbackQuery', { callback_query_id: cq.id });
    return;
  }
  let view: any = null;
  let note = '';
  if (data === 'p2:home' || !data.startsWith('p2:')) view = card();
  else if (data === 'p2:src') view = srcCard();
  else if (data.startsWith('p2:t:')) {
    const chat = data.slice(5);
    const r = S('SELECT * FROM sources WHERE chat=?').get(chat);
    if (r) { S('UPDATE sources SET status=? WHERE chat=?').run(r.status === 'on' ? 'off' : 'on', chat); touch(); note = r.status === 'on' ? '⏸ Roka' : '▶️ Chalu'; }
    view = srcCard();
  } else if (data.startsWith('p2:on:')) {
    const chat = data.slice(6);
    const kc = S('SELECT * FROM known_chats WHERE chat=?').get(chat);
    addSource({ id: chat, title: kc?.title || chat, type: kc?.type || '' }, from, 'on');
    note = '✅ Chalu';
    const hubs = hubsAll().filter((h: any) => h.visible !== false);
    if (hubs.length > 1 && !connAll()[chat]) { // more than one hub: ask which one this chat's videos belong to (fixed from then on)
      view = { text: `✅ <b>${esc(kc?.title || chat)}</b> chalu. Iski videos kis hub me jaayein?`, markup: { inline_keyboard: hubs.map((h: any) => [{ text: h.title || (h.slug === 'bwa' ? 'Berojgar With Aarav' : h.slug), callback_data: 'p2:h:' + chat + ':' + h.slug }]) } };
    } else view = { text: `✅ <b>${esc(kc?.title || chat)}</b> se videos auto-aa rahi hain.`, markup: { inline_keyboard: [[{ text: '📡 Sources', callback_data: 'p2:src' }]] } };
  } else if (data.startsWith('p2:h:')) {
    const m = /^p2:h:(-?\d+):([a-z0-9-]+)$/.exec(data);
    try {
      if (!m) throw new Error('bad');
      const r = connectChat(m[1], m[2], { by: from });
      note = '✅ Hub set';
      view = { text: `✅ Ab is chat ki videos sirf hub <b>${esc(hubGet(r.hub)?.title || r.hub)}</b> me jaayengi.`, markup: { inline_keyboard: [[{ text: '📡 Sources', callback_data: 'p2:src' }]] } };
    } catch (e: any) { note = 'Nahi ho paya'; view = { text: '⚠️ ' + esc(String(e?.message || e).replace(/^already_connected:/, 'Pehle se is hub se juda hai: ')), markup: { inline_keyboard: [[{ text: '📡 Sources', callback_data: 'p2:src' }]] } }; }
  } else if (data.startsWith('p2:no:')) {
    const chat = data.slice(6);
    const kc = S('SELECT * FROM known_chats WHERE chat=?').get(chat);
    S("INSERT OR IGNORE INTO sources(chat,title,type,status,added_by,added) VALUES(?,?,?,'off',?,?)").run(chat, kc?.title || chat, kc?.type || '', from, now());
    view = { text: `🚫 Theek hai, <b>${esc(kc?.title || chat)}</b> ignore.`, markup: { inline_keyboard: [[{ text: '📡 Sources', callback_data: 'p2:src' }]] } };
  }
  await bot('answerCallbackQuery', { callback_query_id: cq.id, text: note || undefined });
  if (view && msg) {
    const r = await bot('editMessageText', { chat_id: msg.chat.id, message_id: msg.message_id, text: view.text, parse_mode: 'HTML', reply_markup: view.markup, disable_web_page_preview: true });
    if (!r.ok && !/not modified/i.test(String(r.description))) await bot('sendMessage', { chat_id: msg.chat.id, text: view.text, parse_mode: 'HTML', reply_markup: view.markup });
  }
}
export async function pp2HandleUpdate(u: any) {
  try {
    if (await readerSystem?.mainUpdate(u)) return;
    if (u.my_chat_member) return await onMyChatMember(u.my_chat_member);
    if (u.callback_query) return await onCallback(u.callback_query);
    if (u.channel_post) return await onPost(u.channel_post);
    if (u.edited_channel_post) return onEditedPost(u.edited_channel_post);
    if (u.edited_message) return onEditedPost(u.edited_message);
    if (u.message) return await onMessage(u.message);
  } catch (e) {
    console.error('[pp2] update error', e);
  }
}

// ---------- lecture adapter for the existing stream code ----------
export function pp2Lecture(id: string): any {
  if (!db || !/^[vp][A-Za-z0-9]{8,16}$/.test(String(id))) return undefined;
  const r = S(`SELECT * FROM items WHERE id=? AND removed=0 AND NOT EXISTS (SELECT 1 FROM staged_items si
    JOIN staged_batches b ON b.id=si.batch_id WHERE si.item_id=items.id AND (b.status<>'live' OR items.hidden=1))`).get(String(id));
  if (!r) return undefined;
  return {
    id: r.id, opaqueId: r.id, title: stripOrderNo(r.title), courseId: '', subjectId: '', topicId: '',
    telegramMessageId: r.smsg, telegramChatId: r.schat, telegramFileId: r.fid || '', telegramFileHash: '',
    fileSize: r.size || undefined, videoStreamType: 'proxy_mtproto', durationSeconds: r.dur || 0, mime: r.mime,
  };
}
const etagSecret = crypto.randomBytes(16);
export function pp2Etag(messageId: number, size: number) {
  return '"' + crypto.createHmac('sha256', etagSecret).update(messageId + ':' + size).digest('base64url').slice(0, 20) + '"';
}

// ---------- public API (no internal ids, names of sources, or file ids) ----------
const fmtDur = (s: number) => (s > 0 ? (s >= 3600 ? `${Math.floor(s / 3600)}:${String(Math.floor((s % 3600) / 60)).padStart(2, '0')}` : `${Math.floor(s / 60)}`) + ':' + String(s % 60).padStart(2, '0') : '');
function pubItem(r: any) {
  return { id: r.id, t: stripOrderNo(r.title), k: r.kind, d: fmtDur(r.dur || 0), th: r.thumb ? `/api/v2/th/${r.id}` : undefined, ds: r.descr ? stripOrderNo(r.descr) : undefined };
}
function pubNode(n: any) {
  return { id: n.id, name: stripOrderNo(n.name), kind: n.kind, code: n.code || undefined, color: n.color || undefined, banner: n.banner || undefined, n: countUnder(n.id) };
}
const SITE_DEFAULT = {
  name: 'Rojgar Bull', tagline: '', logoText: 'RB', logoUrl: '', accent: '#0F6B66', notice: '', noticeOn: false, pdf: true,
  maint: false, maintMsg: 'Website par abhi nayi classes update ho rahi hain. Kripya kuch der baad aayein.',
  watermark: '', speed: true, gateOn: false, gateUrl: '', gateText: 'Join karein', gateMsg: '',
  srcStatus: false, // admin only (never in pubSite): short status reply in the source chat after ingest; also needs SRC_STATUS=1
  dupAuto: true, // admin only: skip duplicate uploads (same course: title+length or length+size)
};
function siteCfg() {
  return { ...SITE_DEFAULT, ...(kvGet('site', {}) || {}), ...(process.env.SITE_NAME ? { name: process.env.SITE_NAME } : {}),
    ...(process.env.SITE_TAGLINE ? { tagline:process.env.SITE_TAGLINE } : {}), ...(process.env.SITE_LOGO_URL ? {logoUrl:process.env.SITE_LOGO_URL} : {}) };
}

// ---------- hubs (Dec 6 2026) ----------
// A hub = one button on the home hub. Every ROOT course belongs to one hub (nodes.hub, NULL = 'bwa', so the current site IS hub bwa).
// Config lives in kv 'hubs' (replicated with the catalog). Nothing changes for the current site until a second hub exists.
const HUB_LAYOUTS = ['course-subject-topic', 'flat-list'];
const HUB_SLUG = /^[a-z0-9][a-z0-9-]{0,30}$/;
function hubsAll(): any[] {
  const h = kvGet('hubs', null);
  const list: any[] = Array.isArray(h) ? h.filter((x: any) => x && HUB_SLUG.test(String(x.slug))) : [];
  if (!list.some((x) => x.slug === 'bwa')) list.unshift({ slug: 'bwa', title: '', icon: '', accent: '', ord: 0, visible: true, layout: 'course-subject-topic', rules: {} });
  return list.sort((a, b) => (Number(a.ord) || 0) - (Number(b.ord) || 0));
}
function hubGet(slug: string) { return hubsAll().find((x) => x.slug === slug) || null; }
function hubOfNode(id: string | null): string {
  const root = pathOf(id)[0];
  return String(root?.hub || 'bwa');
}
// hub-v15: a hub's catalog answers only on its own host. The root host (hub grid) serves none.
function hubReqOk(req: any, nodeId: string | null): boolean {
  if (atRoot(req)) return false;
  const hub = reqHub(req);
  return !!hub && hubOfNode(nodeId) === hub;
}
// hub-v16: admin किन hosts पर serve हो — MAIN admin hosts + per-hub admin hosts.
// MAIN = bare ADMIN_BASE_DOMAIN + ADMIN_HOSTS की bare entries (comma/space-separated list).
// Hub admin = किसी भी MAIN host का single-label subdomain (<slug>.<main>), या ADMIN_HOSTS में explicit `host=slug`.
// दोनों env खाली → कुछ configured नहीं: पुराना behavior (admin हर host पर)।
function adminBaseDomain(): string { return String(process.env.ADMIN_BASE_DOMAIN || '').toLowerCase().replace(/^\./, '').trim(); }
function adminExtraHosts(): { host: string; hub: string }[] {
  const out: { host: string; hub: string }[] = [];
  for (const ent of String(process.env.ADMIN_HOSTS || '').split(/[\s,]+/).filter(Boolean)) {
    const ix = ent.indexOf('=');
    if (ix > 0) out.push({ host: ent.slice(0, ix).toLowerCase().replace(/^\./, '').trim(), hub: ent.slice(ix + 1).trim() });
    else out.push({ host: ent.toLowerCase().replace(/^\./, '').trim(), hub: '' });
  }
  return out.filter((e) => e.host);
}
function adminMainHosts(): string[] {
  const out = adminBaseDomain() ? [adminBaseDomain()] : [];
  for (const e of adminExtraHosts()) if (!e.hub && !out.includes(e.host)) out.push(e.host);
  return out;
}
function adminHostsConfigured(): boolean { return adminMainHosts().length > 0 || adminExtraHosts().some((e) => e.hub); }
// '' = MAIN admin host, '<slug>' = hub admin host, null = admin host नहीं। Unconfigured पर भी null (पुरानी adminSub semantics) —
// server.ts के gates के लिए permissive variant pp2AdminHostScope नीचे है।
function adminHostScopeRaw(host0: string): string | null {
  if (!adminHostsConfigured()) return null;
  const host = String(host0 || '').toLowerCase().split(':')[0];
  if (!host) return null;
  const mains = adminMainHosts();
  if (mains.includes(host)) return '';
  for (const e of adminExtraHosts()) if (e.hub && e.host === host) return e.hub;
  for (const m of mains) if (host.endsWith('.' + m)) { const l = host.slice(0, host.length - m.length - 1); if (/^[a-z0-9-]{1,31}$/.test(l)) return l; }
  return null;
}
function adminHostSub(req: any): string | null { return adminHostScopeRaw(String(req?.headers?.host || '')); }
// server.ts के route gates के लिए: unconfigured → '' (पुराना any-host behavior), configured → raw scope।
export function pp2AdminHostScope(host: string): string | null { return adminHostsConfigured() ? adminHostScopeRaw(host) : ''; }
export function pp2AdminMainHosts(): string[] { return adminMainHosts(); }
export function pp2AdminConfigured(): boolean { return adminHostsConfigured(); }

// hub-v12: scope of a hub's own admin panel (x-admin-hub header). '' = the MAIN (global) admin: no filtering.
function adminScope(req: any): string {
  const h = String(req?.headers?.['x-admin-hub'] || '').toLowerCase().trim();
  return h && hubGet(h) ? h : '';
}
/** every node id under a hub's root courses (courses themselves included) */
function hubNodeIds(slug: string): Set<string> {
  const out = new Set<string>();
  const walk = (parent: string | null) => { for (const n of nodeKids(parent)) { if (parent === null && String((n as any).hub || 'bwa') !== slug) continue; out.add(n.id); walk(n.id); } };
  walk(null);
  return out;
}
/** hub a source chat belongs to: its connection, else its mapped folder, else bwa */
function hubOfSource(r: any): string {
  const c = connHubOf(String(r.chat)); if (c) return c;
  return r.map && getNode(r.map) ? hubOfNode(r.map) : 'bwa';
}

// hub of a request: ?hub= / x-hub header, else Host label under PP_HUB_BASE (inert unless that env is set), else the default hub bwa. null = unknown hub.
function reqHub(req: any): string | null {
  let h = String(req.query?.hub || req.headers?.['x-hub'] || '').toLowerCase().trim();
  const base = String(process.env.PP_HUB_BASE || '').toLowerCase().replace(/^\./, '');
  if (!h && base) {
    const host = String(req.headers?.host || '').toLowerCase().replace(/:\d+$/, '');
    if (host.endsWith('.' + base)) h = host.slice(0, -(base.length + 1)).split('.').pop() || '';
  }
  if (!h) return 'bwa';
  return hubGet(h) ? h : null;
}
// PP_HUB_ROOT=1: the bare base host (rojgarpro.cc.cd / www.) is the hub home grid; subdomains are hubs. Off by default (root stays the current site).
function atRoot(req: any): boolean {
  if (process.env.PP_HUB_ROOT !== '1') return false;
  const base = String(process.env.PP_HUB_BASE || '').toLowerCase().replace(/^\./, '');
  if (!base || String(req.query?.hub || req.headers?.['x-hub'] || '')) return false;
  const host = String(req.headers?.host || '').toLowerCase().replace(/:\d+$/, '');
  return host === base || host === 'www.' + base;
}
// After the root flips to the hub grid, old BWA site links on the bare host (any path or query except /h*) go to the same path on bwa.<base>.
// Only reached from the SPA page fallback, so API/stream/asset/admin/bot routes on the root host keep working.
export function pp2RootRedirect(req: any): string | null {
  if (!atRoot(req) || !['GET', 'HEAD'].includes(String(req.method))) return null;
  const url = String(req.originalUrl || req.url || '/');
  const pathOnly = url.split('?')[0];
  if (pathOnly === '/' && !url.includes('?')) return null;
  const base = String(process.env.PP_HUB_BASE || '').replace(/^\./, '');
  const proto = String(req.headers?.['x-forwarded-proto'] || '').split(',')[0].trim() === 'http' ? 'http' : 'https';
  // hub-v15: hub pages live on their own hosts; /h/<slug> on the root host moves there, /h collapses to the grid
  if (/^\/h\/?$/.test(pathOnly)) return `${proto}://${base}/`;
  const hm = pathOnly.match(/^\/h\/([a-z0-9-]{1,31})\/?$/i);
  if (hm) return `${proto}://${hm[1].toLowerCase()}.${base}/`;
  return `${proto}://bwa.${base}${url.startsWith('/') ? url : '/' + url}`;
}
function hubLocked(src: any): boolean {
  // a slot bound to a non-bwa hub never lets a caption "Course:" line create courses outside its hub
  return !!(src?.map && getNode(src.map) && hubOfNode(src.map) !== 'bwa');
}
function hubSave(b: any) {
  const slug = String(b.slug || '').toLowerCase().trim();
  if (!HUB_SLUG.test(slug)) throw new Error('slug: a-z 0-9 - (max 31)');
  const layout = String(b.layout || 'course-subject-topic');
  if (!HUB_LAYOUTS.includes(layout)) throw new Error('layout unknown');
  const title = String(b.title ?? '').replace(/[\u0000-\u001f<>]+/g, ' ').trim().slice(0, 40);
  if (!title && slug !== 'bwa') throw new Error('title chahiye');
  const accent = String(b.accent || '');
  if (accent && !/^#[0-9a-fA-F]{6}$/.test(accent)) throw new Error('accent #RRGGBB');
  const icon = String(b.icon || '').slice(0, 300);
  if (/^\s*(javascript|data):/i.test(icon)) throw new Error('icon invalid');
  const rules = b.rules && typeof b.rules === 'object' ? b.rules : {};
  if (JSON.stringify(rules).length > 2000) throw new Error('rules bahut bade');
  const list = hubsAll();
  const old = list.find((x) => x.slug === slug);
  const imgOk = (v: any) => { const t = String(v ?? '').trim(); if (!t) return ''; if (/^https?:\/\/\S{3,500}$/i.test(t)) return t; if (t.length <= 280_000 && /^data:image\/(png|jpe?g|webp|gif);base64,[A-Za-z0-9+/=]+$/.test(t)) return t; throw new Error('logo/banner: https link ya chhoti image (200 KB tak)'); };
  const desc = b.desc === undefined ? String(old?.desc || '') : String(b.desc).replace(/[\u0000-\u001f<>]+/g, ' ').trim().slice(0, 200);
  const logo = b.logo === undefined ? String(old?.logo || '') : imgOk(b.logo);
  const banner = b.banner === undefined ? String(old?.banner || '') : imgOk(b.banner);
  const accent2 = b.accent2 === undefined ? String(old?.accent2 || '') : String(b.accent2 || '');
  if (accent2 && !/^#[0-9a-fA-F]{6}$/.test(accent2)) throw new Error('accent2 #RRGGBB');
  const row = { slug, title, icon, accent, accent2, desc, logo, banner, layout, rules, visible: b.visible !== false, ord: Number.isFinite(Number(b.ord)) ? Number(b.ord) : (old?.ord ?? list.length) };
  kvSet('hubs', [...list.filter((x) => x.slug !== slug), row]);
  return row;
}
// ---------- bots, connections and calls (Dec 6 2026) ----------
// Bot tree: one main bot on top; admin bots (= teacher bots, one kind) under it; helper bots under their admin; workers anywhere.
// A connection = one group/channel fixed to ONE hub. State lives in kv (replicated with the catalog): 'bots', 'conn', 'calls'.
const BOT_KINDS = ['main', 'admin', 'helper', 'worker'];
const BOT_ID = /^[a-z0-9][a-z0-9_-]{1,31}$/;
function botsAll(): any[] { const l = kvGet('bots', []); return Array.isArray(l) ? l.filter((x: any) => x && BOT_ID.test(String(x.id))) : []; }
function botGet(id: string) { return botsAll().find((x) => x.id === id) || null; }
function botDepth(id: string): number { let d = 0, c = botGet(id); const seen = new Set<string>(); while (c && c.parent && !seen.has(c.id)) { seen.add(c.id); d++; c = botGet(c.parent); } return d; }
function botSave(b: any) {
  const id = String(b.id || '').toLowerCase().trim();
  if (!BOT_ID.test(id)) throw new Error('bot id: a-z 0-9 _ - (2-32)');
  const kind = String(b.kind || '');
  if (!BOT_KINDS.includes(kind)) throw new Error('kind: main | admin | helper | worker');
  const list = botsAll(); const old = list.find((x) => x.id === id);
  let parent = b.parent === undefined ? String(old?.parent || '') : String(b.parent || '');
  if (kind === 'main') { parent = ''; const other = list.find((x) => x.kind === 'main' && x.id !== id); if (other) throw new Error('Main bot pehle se hai: ' + other.id); }
  else {
    if (!parent) { const m = list.find((x) => x.kind === 'main'); parent = m ? m.id : ''; }
    if (parent === id) throw new Error('bot apna parent nahi ho sakta');
    if (parent) { const p = botGet(parent); if (!p) throw new Error('parent bot nahi mila'); if (kind === 'helper' && p.kind !== 'admin' && p.kind !== 'main') throw new Error('helper ka parent admin (ya main) bot hona chahiye'); if (kind === 'admin' && p.kind !== 'main') throw new Error('admin bot main ke neeche hota hai'); let c: any = p; for (let i = 0; c && i < 10; i++) { if (c.parent === id) throw new Error('loop'); c = botGet(c.parent); } }
  }
  const hub = b.hub === undefined ? String(old?.hub || '') : String(b.hub || '');
  if (hub && !hubGet(hub)) throw new Error('Hub nahi mila');
  const row = { id, kind, label: String(b.label ?? old?.label ?? id).replace(/[\u0000-\u001f<>]+/g, ' ').trim().slice(0, 60) || id, parent, tg: String(b.tg ?? old?.tg ?? '').replace(/[^A-Za-z0-9_]/g, '').slice(0, 40), teacher: String(b.teacher ?? old?.teacher ?? '').replace(/[\u0000-\u001f<>]+/g, ' ').trim().slice(0, 60), hub, status: b.status === 'off' ? 'off' : (b.status === 'on' ? 'on' : String(old?.status || 'on')), at: old?.at || now() };
  kvSet('bots', [...list.filter((x) => x.id !== id), row]);
  return row;
}
function botDel(id: string) {
  const list = botsAll();
  if (list.some((x) => x.parent === id)) throw new Error('Is bot ke neeche aur bots hain, pehle unhe hatao/move karo');
  kvSet('bots', list.filter((x) => x.id !== id));
}
function connAll(): Record<string, any> { const c = kvGet('conn', {}); return c && typeof c === 'object' && !Array.isArray(c) ? c : {}; }
/** The hub a chat is connected to, or '' when it is not connected. Pre-existing sources count: a slot in a hub, or a plain source = bwa (today's behavior). */
function connHubOf(chat: string): string {
  const c = connAll()[chat]; if (c?.hub && hubGet(c.hub)) return c.hub;
  const src: any = S('SELECT * FROM sources WHERE chat=?').get(chat);
  if (!src || (src.status !== 'on' && src.status !== 'off')) return '';
  if (src.map && getNode(src.map)) return hubOfNode(src.map);
  return 'bwa';
}
/** Connect (or move, when force) a chat to ONE hub. Non-bwa hubs get a course inside the hub; every later video from this chat lands there only. */
function connectChat(chat: string, hub: string, o: { title?: string; type?: string; by?: number; bot?: string; name?: string; force?: boolean }) {
  if (!hubGet(hub)) throw new Error('Hub nahi mila');
  const cur = connHubOf(chat);
  if (cur && cur !== hub && !o.force) throw new Error('already_connected:' + cur);
  const kc: any = S('SELECT * FROM known_chats WHERE chat=?').get(chat);
  addSource({ id: chat, title: o.title || kc?.title || chat, type: o.type || kc?.type || '' }, Number(o.by) || 0, 'on');
  const bot = o.bot ? botGet(o.bot) : null;
  let target = '';
  const src: any = S('SELECT * FROM sources WHERE chat=?').get(chat);
  if (hub !== 'bwa') {
    if (src?.map && getNode(src.map) && hubOfNode(src.map) === hub) target = src.map;
    else { const r: any = doOp({ op: 'slot.bind', chat, hub, teacher: bot?.teacher || '', name: o.name || o.title || kc?.title || chat, on: true }); target = r.target; }
  } else if (src?.map && getNode(src.map) && hubOfNode(src.map) !== 'bwa') {
    S('UPDATE sources SET map=NULL WHERE chat=?').run(chat); // moved back to bwa: new videos use bwa's normal flow
  }
  const c = connAll(); c[chat] = { hub, bot: o.bot || c[chat]?.bot || '', at: now() }; kvSet('conn', c);
  touch();
  return { hub, target };
}
function connList() {
  const c = connAll();
  return S('SELECT * FROM sources').all().map((r: any) => {
    const hub = connHubOf(String(r.chat)); const h = hub ? hubGet(hub) : null;
    return { chat: r.chat, title: r.title, type: r.type, status: r.status, hub, hubTitle: h ? (h.title || (h.slug === 'bwa' ? 'Berojgar With Aarav' : h.slug)) : '', mapLabel: r.map && getNode(r.map) ? pathOf(r.map).map((x: any) => x.name).join(' › ') : '', bot: c[r.chat]?.bot || '', at: c[r.chat]?.at || r.added, items: Number(S('SELECT count(*) c FROM items WHERE src=? AND removed=0').get(String(r.chat))?.c || 0) };
  });
}
function callsAll(): any[] { const l = kvGet('calls', []); return Array.isArray(l) ? l : []; }
function botApiOk(req: any): boolean {
  const key = String(process.env.PP_BOT_API_KEY || '').trim(); if (key.length < 16) return false;
  const a = Buffer.from(String(req.headers?.['x-bot-key'] || '')), b = Buffer.from(key);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}
export const pp2BotsForTest = { botSave, botsAll, connectChat, connHubOf, connList, botDepth };

/** Public URL of a hub image: an https link as is, a small uploaded file through /api/v2/hub-img (the data URL stays out of the list payloads). */
function hubImgUrl(h: any, kind: 'logo' | 'banner'): string | undefined {
  const v = String(h?.[kind] || ''); if (!v) return undefined;
  return /^data:/.test(v) ? `/api/v2/hub-img/${h.slug}/${kind}?v=${v.length}` : v;
}
function pubHubs() {
  return hubsAll().filter((h) => h.visible !== false).map((h) => {
    const roots = nodeKids(null).filter((c: any) => !c.hidden && String(c.hub || 'bwa') === h.slug);
    return { slug: h.slug, title: h.title || (h.slug === 'bwa' ? 'Berojgar With Aarav' : h.slug), icon: h.icon || undefined, accent: h.accent || undefined, accent2: h.accent2 || undefined, desc: h.desc || undefined,
      logo: hubImgUrl(h, 'logo'), banner: hubImgUrl(h, 'banner'), courses: roots.length, n: roots.reduce((a: number, c: any) => a + countUnder(c.id), 0) };
  });
}
function pubSite(hub = 'bwa') {
  const c: any = siteCfg();
  const h = hub !== 'bwa' ? hubGet(hub) : null;
  if (h) { c.name = h.title || c.name; c.accent = h.accent || c.accent; c.tagline = ''; c.logoUrl = /^https?:/i.test(h.icon || '') ? h.icon : ''; c.logoText = h.title ? String(h.title).slice(0, 2).toUpperCase() : c.logoText; }
  return {
    name: c.name, tagline: c.tagline || undefined, logoText: c.logoText, logo: c.logoUrl || undefined, accent: c.accent, notice: c.noticeOn ? c.notice : '', pdf: c.pdf !== false,
    maint: !!c.maint, maintMsg: c.maint ? c.maintMsg : undefined, wm: c.watermark || undefined, speed: c.speed !== false,
    gate: c.gateOn && c.gateUrl ? { url: c.gateUrl, text: c.gateText || 'Join', msg: c.gateMsg || '' } : undefined,
  };
}
export function pp2Gate() { const c = siteCfg(); return c.gateOn && c.gateUrl ? { url: String(c.gateUrl), text: String(c.gateText || 'Join'), msg: String(c.gateMsg || '') } : null; }
export function pp2SiteName() { return String(siteCfg().name || 'Rojgar Bull'); }
function slides(all = false) {
  const s = (kvGet('slides', []) || []) as any[];
  return all ? s : s.filter((x) => x.on !== false && x.img);
}
function pubJson(res: any, body: any, maxAge = 5) {
  res.setHeader('Cache-Control', `public, max-age=${maxAge}`);
  res.json(body);
}
function bad(res: any, code = 404) {
  res.status(code).json({ ok: false, error: code === 404 ? 'Not found' : 'Error' });
}
function registerPublic(app: any) {
  app.get('/api/v2/home', (req: any, res: any) => {
    if (atRoot(req)) return bad(res); // hub-v15: the root host is the hub grid only; a hub's home lives on its own host
    const hub = reqHub(req);
    if (!hub) return bad(res);
    const body = cached('home:' + hub, () => {
      const flat = hub !== 'bwa' && hubGet(hub)?.layout === 'flat-list';
      const courses = nodeKids(null).filter((c: any) => !c.hidden && String(c.hub || 'bwa') === hub).map(pubNode).filter((c: any) => c.n > 0);
      const latest = S('SELECT i.* FROM items i WHERE i.removed=0 AND i.hidden=0 ORDER BY i.created DESC LIMIT ' + (hub === 'bwa' ? 60 : 600)).all()
        .filter((r: any) => nodeVisible(r.folder) && hubOfNode(r.folder) === hub).slice(0, flat ? 60 : 12).map((r: any) => flat ? { ...pubItem(r), r: pathOf(r.folder).map((x: any) => x.id) } : pubItem(r));
      const sl = (hub !== 'bwa' ? [] : slides()).map((x: any) => ({ img: x.img, title: x.title || '', to: x.course && getNode(x.course) && nodeVisible(x.course) ? x.course : undefined, url: !x.course && x.url ? x.url : undefined }));
      return { ok: true, site: pubSite(hub), hub, slides: sl, courses: flat ? [] : courses, latest, flat: flat || undefined };
    });
    sendCatalogJson(req, res, body);
  });
  app.get('/api/v2/hubs', (req: any, res: any) => {
    const aSub = adminHostSub(req);
    // hub-v15: public cards carry no content counts (courses/videos are hub data, shown only on the hub's own host and in admin)
    sendCatalogJson(req, res, { ...cached('hubs', () => ({ ok: true, site: { name: pubSite().name, accent: pubSite().accent }, hubs: pubHubs().map(({ courses, n, ...card }: any) => card) })), at: atRoot(req) ? 'root' : undefined, base: process.env.PP_HUB_ROOT === '1' ? String(process.env.PP_HUB_BASE || '').replace(/^\./, '') || undefined : undefined, sub: process.env.PP_HUB_ROOT === '1' && !atRoot(req) ? (reqHub(req) || undefined) : undefined, adminBase: adminBaseDomain() || undefined, adminMain: adminMainHosts()[0] || undefined, adminSub: aSub === null ? undefined : aSub });
  });
  app.get('/api/v2/n/:id', (req: any, res: any) => {
    const id = String(req.params.id);
    const n = getNode(id);
    if (!n || !nodeVisible(id)) return bad(res);
    if (!hubReqOk(req, id)) return bad(res); // hub-v15
    const body = cached('n:' + id, () => ({
      ok: true,
      node: pubNode(n),
      path: pathOf(id).map((x: any) => ({ id: x.id, name: stripOrderNo(x.name), kind: x.kind })),
      children: n.kind === 'folder' ? [] : nodeKids(id).filter((k: any) => !k.hidden).map(pubNode).filter((k: any) => k.n > 0),
    }));
    sendCatalogJson(req, res, body);
  });
  app.get('/api/v2/f/:id', (req: any, res: any) => {
    const id = String(req.params.id);
    const n = getNode(id);
    if (!n || n.kind !== 'folder' || !nodeVisible(id)) return bad(res);
    if (!hubReqOk(req, id)) return bad(res); // hub-v15
    const p = Math.max(0, Math.min(100000, Number(req.query.p) || 0));
    const k = req.query.k === 'p' ? 'p' : req.query.k === 'v' ? 'v' : '';
    const body = cached(`f:${id}:${p}:${k}`, () => {
      const rows = k
        ? S('SELECT * FROM items WHERE folder=? AND removed=0 AND hidden=0 AND kind=? ORDER BY ord LIMIT ? OFFSET ?').all(id, k, PAGE + 1, p * PAGE)
        : S('SELECT * FROM items WHERE folder=? AND removed=0 AND hidden=0 ORDER BY ord LIMIT ? OFFSET ?').all(id, PAGE + 1, p * PAGE);
      const nv = S("SELECT count(*) c FROM items WHERE folder=? AND removed=0 AND hidden=0 AND kind='v'").get(id).c;
      const np = S("SELECT count(*) c FROM items WHERE folder=? AND removed=0 AND hidden=0 AND kind='p'").get(id).c;
      return {
        ok: true, node: pubNode(n), path: pathOf(id).map((x: any) => ({ id: x.id, name: stripOrderNo(x.name), kind: x.kind })),
        items: rows.slice(0, PAGE).map(pubItem), p, more: rows.length > PAGE, total: k === 'p' ? np : k === 'v' ? nv : nv + np, nv, np,
      };
    });
    sendCatalogJson(req, res, body);
  });
  app.get('/api/v2/q', (req: any, res: any) => {
    const s = String(req.query.s || '').trim().slice(0, 80);
    const p = Math.max(0, Math.min(200, Number(req.query.p) || 0));
    if (s.length < 2) return sendCatalogJson(req,res, { ok: true, items: [], more: false, p });
    if (atRoot(req)) return sendCatalogJson(req,res, { ok: true, items: [], more: false, p }); // hub-v15: no catalog search on the root host
    const hub = reqHub(req);
    if (!hub) return bad(res);
    const body = cached(`q:${hub}:${s.toLowerCase()}:${p}`, () => {
      const terms = s.toLowerCase().replace(/["*():^]/g, ' ').split(/\s+/).filter(Boolean).slice(0, 6);
      const match = terms.map((t) => `"${t}"*`).join(' ');
      let rows: any[] = [];
      try {
        rows = S(`SELECT i.* FROM items i WHERE i.rowid IN (SELECT rowid FROM items_fts WHERE items_fts MATCH ? ORDER BY rowid DESC LIMIT ?) AND i.removed=0 AND i.hidden=0 ORDER BY i.rowid DESC LIMIT ? OFFSET ?`).all(match, (p + 3) * PAGE * 2, PAGE * 2 + 1, p * PAGE);
      } catch {
        rows = S(`SELECT * FROM items WHERE removed=0 AND hidden=0 AND title LIKE ? ORDER BY created DESC LIMIT ? OFFSET ?`).all('%' + s + '%', PAGE * 2 + 1, p * PAGE);
      }
      const vis = rows.filter((r) => nodeVisible(r.folder) && hubOfNode(r.folder) === hub);
      return {
        ok: true, p, more: rows.length > PAGE,
        items: vis.slice(0, PAGE).map((r) => {
          const pth = pathOf(r.folder);
          return { ...pubItem(r), f: r.folder, where: pth.map((x: any) => stripOrderNo(x.name)).join(' › ') };
        }),
      };
    });
    sendCatalogJson(req,res,body);
  });
  app.get('/api/v2/i/:id', (req: any, res: any) => {
    const r = S('SELECT * FROM items WHERE id=? AND removed=0 AND hidden=0').get(String(req.params.id));
    if (!r || !nodeVisible(r.folder)) return bad(res);
    if (!hubReqOk(req, r.folder)) return bad(res); // hub-v15
    const prev = S('SELECT id,title,kind,dur,thumb FROM items WHERE folder=? AND removed=0 AND hidden=0 AND kind=? AND ord<? ORDER BY ord DESC LIMIT 1').get(r.folder, r.kind, r.ord);
    const next = S('SELECT id,title,kind,dur,thumb FROM items WHERE folder=? AND removed=0 AND hidden=0 AND kind=? AND ord>? ORDER BY ord LIMIT 1').get(r.folder, r.kind, r.ord);
    sendCatalogJson(req,res, {
      ok: true, item: pubItem(r), f: r.folder, path: pathOf(r.folder).map((x: any) => ({ id: x.id, name: stripOrderNo(x.name), kind: x.kind })),
      prev: prev ? pubItem(prev) : null, next: next ? pubItem(next) : null,
    });
  });
  app.get('/api/v2/th/:id', async (req: any, res: any) => {
    const id = String(req.params.id);
    const r = S('SELECT thumb FROM items WHERE id=? AND removed=0').get(id);
    if (!r?.thumb) return res.status(404).end();
    const tag = '"t' + crypto.createHash('sha1').update(String(r.thumb)).digest('base64url').slice(0, 16) + '"';
    res.setHeader('ETag', tag);
    res.setHeader('Cache-Control', 'public, no-cache, must-revalidate');
    if (req.headers['if-none-match'] === tag) return res.status(304).end();
    const buf = await thumbGet(String(r.thumb));
    if (!buf) {
      res.setHeader('Cache-Control', 'no-store');
      return res.status(404).end();
    }
    res.setHeader('Content-Type', 'image/jpeg');
    res.setHeader('Content-Length', String(buf.length));
    res.end(buf);
  });
}

// thumbnails: RAM LRU + disk, one storage download per thumbnail (was: every view hit storage)
const thumbRam = new Map<string, Buffer>();
let thumbBytes = 0;
export function pp2Trim() { thumbRam.clear(); thumbMiss.clear(); }
const thumbInflight = new Map<string, Promise<Buffer | null>>();
const thumbMiss = new Map<string, number>();
function thumbFile(key: string) {
  const dir = D.dataPath('thumbcache');
  try { fs.mkdirSync(dir, { recursive: true }); } catch {}
  return path.join(dir, crypto.createHash('sha1').update(key).digest('hex') + '.jpg');
}
async function thumbGet(fileId: string): Promise<Buffer | null> {
  const hit = thumbRam.get(fileId);
  if (hit) { thumbRam.delete(fileId); thumbRam.set(fileId, hit); return hit; }
  if ((thumbMiss.get(fileId) || 0) > Date.now()) return null;
  const run = thumbInflight.get(fileId);
  if (run) return run;
  const p = (async () => {
    const f = thumbFile(fileId);
    try {
      const b = await fs.promises.readFile(f);
      if (b.length) return b;
    } catch {}
    for (let attempt = 0; attempt < 2; attempt++) try {
      if (attempt) await new Promise((r) => setTimeout(r, 700));
      const ctl = AbortSignal.timeout(10000);
      const info: any = await (await fetch(`${D.apiRoot}/bot${D.token()}/getFile?file_id=${encodeURIComponent(fileId)}`, { signal: ctl })).json();
      if (!info.ok) continue;
      const up = await fetch(`${D.apiRoot}/file/bot${D.token()}/${info.result.file_path}`, { signal: AbortSignal.timeout(10000) });
      if (!up.ok) continue;
      const b = Buffer.from(await up.arrayBuffer());
      if (!b.length || b.length > 2 * 1024 * 1024) return null;
      fs.promises.writeFile(f + '.tmp', b).then(() => fs.promises.rename(f + '.tmp', f)).catch(() => {});
      return b;
    } catch {
      // retry once
    }
    return null;
  })();
  thumbInflight.set(fileId, p);
  try {
    const b = await p;
    if (b) {
      thumbRam.set(fileId, b);
      thumbBytes += b.length;
      // lean: small RAM LRU (count + bytes); every thumbnail also lives on disk (thumbcache)
      while (thumbRam.size > 400 || thumbBytes > 8 * 1024 * 1024) {
        const k = thumbRam.keys().next().value as string;
        if (k === undefined) break;
        thumbBytes -= thumbRam.get(k)?.length || 0;
        thumbRam.delete(k);
      }
    } else { thumbMiss.set(fileId, Date.now() + 15_000); if (thumbMiss.size > 5000) thumbMiss.clear(); }
    return b;
  } finally {
    thumbInflight.delete(fileId);
  }
}
export function pp2MemStats() {
  let tb = 0;
  for (const b of thumbRam.values()) tb += b.length;
  return { thumbs: thumbRam.size, thumbMb: Math.round(tb / 104857.6) / 10, cacheKeys: cache.size, thumbMiss: thumbMiss.size };
}
export function pp2NewestVideoIds(n = 30): string[] {
  if (!db) return [];
  try {
    return S("SELECT id FROM items WHERE removed=0 AND hidden=0 AND kind='v' ORDER BY created DESC LIMIT ?").all(n).map((r: any) => r.id);
  } catch {
    return [];
  }
}

// ---------- admin API v2 (password session from the existing admin login) ----------
function aItem(r: any) {
  const src = r.src ? S('SELECT title FROM sources WHERE chat=?').get(r.src) : null;
  return { id: r.id, t: r.title, ds: r.descr || '', k: r.kind, d: fmtDur(r.dur || 0), size: r.size, hidden: !!r.hidden, removed: !!r.removed, f: r.folder, src: src?.title || '', at: r.created, no: r.seq ?? undefined, tgid: r.smsg, tglink: r.schat && r.smsg ? 'https://t.me/c/' + String(r.schat).replace(/^-100/, '') + '/' + r.smsg : '', mime: r.mime || '' };
}
function aNode(n: any) {
  return { id: n.id, name: n.name, kind: n.kind, hidden: !!n.hidden, banner: n.banner || '', color: n.color || '', code: n.code || '', acode: n.acode || '', sys: n.sys || '', n: adminCountUnder(n.id), kids: S('SELECT count(*) c FROM nodes WHERE parent=?').get(n.id).c };
}
function moveNodeOrd(id: string, dir: string, pos?: number) {
  const n = getNode(id);
  if (!n) throw new Error('nahi mila');
  const sib = nodeKids(n.parent);
  const i = sib.findIndex((x: any) => x.id === id);
  const j = dir === 'up' ? i - 1 : dir === 'top' ? 0 : dir === 'bottom' ? sib.length - 1 : dir === 'pos' ? Math.max(0, Math.min(sib.length - 1, (pos || 1) - 1)) : i + 1;
  if (j < 0 || j >= sib.length || i === j) return;
  const [it] = sib.splice(i, 1);
  sib.splice(j, 0, it);
  sib.forEach((x: any, k: number) => S('UPDATE nodes SET ord=? WHERE id=?').run(k + 1, x.id));
}
function moveItemOrd(id: string, dir: string, pos?: number) {
  const r = S('SELECT * FROM items WHERE id=?').get(id);
  if (!r) throw new Error('nahi mila');
  if (dir === 'up' || dir === 'down') {
    const o = dir === 'up'
      ? S('SELECT id,ord FROM items WHERE folder=? AND removed=0 AND ord<? ORDER BY ord DESC LIMIT 1').get(r.folder, r.ord)
      : S('SELECT id,ord FROM items WHERE folder=? AND removed=0 AND ord>? ORDER BY ord LIMIT 1').get(r.folder, r.ord);
    if (!o) return;
    S('UPDATE items SET ord=? WHERE id=?').run(o.ord, r.id);
    S('UPDATE items SET ord=? WHERE id=?').run(r.ord, o.id);
    return;
  }
  if (dir === 'top') {
    const m = S('SELECT min(ord) m FROM items WHERE folder=?').get(r.folder);
    S('UPDATE items SET ord=? WHERE id=?').run((m?.m ?? 1) - 1, r.id);
  } else if (dir === 'bottom') {
    const m = S('SELECT max(ord) m FROM items WHERE folder=?').get(r.folder);
    S('UPDATE items SET ord=? WHERE id=?').run((m?.m ?? 0) + 1, r.id);
  } else if (dir === 'pos' && pos && pos > 0) {
    const ids = S('SELECT id FROM items WHERE folder=? AND removed=0 ORDER BY ord').all(r.folder).map((x: any) => x.id).filter((x: string) => x !== r.id);
    ids.splice(Math.min(ids.length, pos - 1), 0, r.id);
    ids.forEach((x: string, k: number) => S('UPDATE items SET ord=? WHERE id=?').run(k + 1, x));
  }
}
function doOp(b: any): any {
  const op = String(b.op || '');
  const ids: string[] = Array.isArray(b.ids) ? b.ids.map(String).slice(0, 1000) : b.id ? [String(b.id)] : [];
  switch (op) {
    case 'node.create': {
      const hub = b.hub ? String(b.hub) : '';
      if (hub && !b.parent && !hubGet(hub)) throw new Error('Hub nahi mila');
      const id = createNode(b.parent ? String(b.parent) : null, b.name);
      if (hub && !b.parent) S('UPDATE nodes SET hub=? WHERE id=?').run(hub === 'bwa' ? null : hub, id);
      return { id };
    }
    case 'node.rename': S('UPDATE nodes SET name=? WHERE id=?').run(String(b.name || '').trim().slice(0, 120) || 'Untitled', ids[0]); break;
    case 'node.hide': S('UPDATE nodes SET hidden=? WHERE id=?').run(b.hidden ? 1 : 0, ids[0]); break;
    case 'node.order': moveNodeOrd(ids[0], String(b.dir), Number(b.pos) || 0); break;
    case 'node.banner': S('UPDATE nodes SET banner=? WHERE id=?').run(String(b.url || '').slice(0, 500) || null, ids[0]); break;
    case 'node.style': S('UPDATE nodes SET color=?, code=? WHERE id=?').run(String(b.color || '') || null, String(b.code || '').slice(0, 6) || null, ids[0]); break;
    case 'node.acode': S('UPDATE nodes SET acode=? WHERE id=?').run(String(b.acode ?? '').replace(/\s+/g, ' ').trim().slice(0, 24) || null, ids[0]); break;
    case 'node.move': {
      const n = getNode(ids[0]), p = b.parent ? getNode(String(b.parent)) : null;
      if (!n) throw new Error('nahi mila');
      const okParent = n.kind === 'course' ? !p : n.kind === 'subject' ? p?.kind === 'course' : p?.kind === 'subject';
      if (!okParent) throw new Error('Yahan move nahi ho sakta');
      const mx: any = S('SELECT max(ord) m FROM nodes WHERE parent=?').get(p.id);
      S('UPDATE nodes SET parent=?, ord=? WHERE id=?').run(p.id, (mx?.m ?? 0) + 1, n.id);
      break;
    }
    case 'node.delete': {
      const n = getNode(ids[0]);
      if (!n) break;
      const all: string[] = [];
      const walk = (id: string) => { all.push(id); for (const k of S('SELECT id FROM nodes WHERE parent=?').all(id)) walk(k.id); };
      walk(n.id);
      const cnt = all.reduce((s, id) => s + S('SELECT count(*) c FROM items WHERE folder=? AND removed=0').get(id).c, 0);
      if (cnt > 0 && b.confirm !== 'REMOVE') return { needConfirm: true, items: cnt };
      for (const id of all) {
        S('UPDATE items SET removed=1, folder=NULL WHERE folder=?').run(id);
        S('UPDATE sources SET map=NULL WHERE map=?').run(id);
        S('UPDATE sources SET inbox=NULL WHERE inbox=?').run(id);
        S('DELETE FROM nodes WHERE id=?').run(id);
      }
      return { removedItems: cnt };
    }
    case 'item.move': {
      const f = getNode(String(b.folder || ''));
      if (!f) throw new Error('Folder chuno');
      const fid = f.kind === 'folder' ? f.id : folderUnder(f.id);
      let mx: any = S('SELECT max(ord) m FROM items WHERE folder=?').get(fid)?.m ?? 0;
      for (const id of ids) S('UPDATE items SET folder=?, ord=?, removed=0 WHERE id=?').run(fid, ++mx, id);
      return { folder: fid, moved: ids.length };
    }
    case 'item.tgid': {
      // Telegram video ID = the storage-channel message id that the stream reads (admin, Nov 12 2026 preview)
      const r = S('SELECT id FROM items WHERE id=? AND removed=0').get(ids[0]);
      if (!r) throw new Error('Video nahi mila');
      const n = Number(String(b.tgid ?? '').trim());
      if (!Number.isInteger(n) || n <= 0) throw new Error('Telegram video ID ek number hona chahiye (message ID)');
      S('UPDATE items SET smsg=? WHERE id=?').run(n, ids[0]);
      audit(`item.tgid ${ids[0]} -> ${n}`);
      return { id: ids[0], tgid: n };
    }
    case 'item.tglink': {
      // Replace video source from a Telegram post link. Only a post in this video's own storage channel is accepted
      // (the stream reads the storage channel; a post in any other chat cannot be streamed from here).
      const r: any = S('SELECT id, schat FROM items WHERE id=? AND removed=0').get(ids[0]);
      if (!r) throw new Error('Video nahi mila');
      const m = String(b.link || '').trim().match(/^https?:\/\/t\.me\/c\/(\d+)\/(\d+)\/?(?:\?.*)?$/i);
      if (!m) throw new Error('Telegram post ka link daalo, jaise https://t.me/c/…/123 (private channel wala)');
      const full = '-100' + m[1];
      if (full !== String(r.schat)) throw new Error('Ye link is video ke storage channel ka nahi hai. Video pehle wahan copy karo, phir uska link do.');
      const n = Number(m[2]);
      if (!Number.isInteger(n) || n <= 0) throw new Error('Link me message number galat hai');
      S('UPDATE items SET smsg=?, fid=NULL WHERE id=?').run(n, ids[0]);
      audit(`item.tglink ${ids[0]} -> ${n}`);
      return { id: ids[0], tgid: n, replaced: true };
    }
    case 'item.broken': {
      // Broken-video report from our own catalog records (no Telegram calls): what can be checked without playing.
      const out: any[] = [];
      for (const r of S("SELECT * FROM items WHERE removed=0 AND kind='v' ORDER BY created DESC").all() as any[]) {
        const rs: string[] = [];
        if (!r.smsg || Number(r.smsg) <= 0 || !r.schat) rs.push('Telegram message ID nahi hai');
        if (!r.dur || Number(r.dur) <= 0) rs.push('length (duration) 0 hai');
        if (!r.size || Number(r.size) <= 0) rs.push('file size 0 hai');
        if (!String(r.mime || '').startsWith('video/')) rs.push('video type nahi: ' + String(r.mime || '—'));
        if (rs.length) out.push({ id: r.id, t: r.title, where: pathOf(r.folder).map((x: any) => x.name).join(' › '), reasons: rs, tgid: r.smsg, tglink: r.schat && r.smsg ? 'https://t.me/c/' + String(r.schat).replace(/^-100/, '') + '/' + r.smsg : '' });
      }
      return { total: out.length, items: out.slice(0, 300), note: 'Ye report sirf site ke apne records dekhta hai; Telegram par live check is preview me nahi chalta.' };
    }
    case 'item.rename': S('UPDATE items SET title=? WHERE id=?').run(String(b.title || '').trim().slice(0, 160) || 'Video', ids[0]); break;
    case 'item.hide': for (const id of ids) S('UPDATE items SET hidden=? WHERE id=?').run(b.hidden ? 1 : 0, id); break;
    case 'item.remove': for (const id of ids) S('UPDATE items SET removed=1 WHERE id=?').run(id); break;
    case 'item.restore': for (const id of ids) {
      const r = S('SELECT * FROM items WHERE id=?').get(id);
      if (!r) continue;
      const folder = r.folder && getNode(r.folder) ? r.folder : inboxFor(S('SELECT * FROM sources WHERE chat=?').get(r.src) || { chat: r.src });
      S('UPDATE items SET removed=0, folder=? WHERE id=?').run(folder, id);
    } break;
    case 'item.order': moveItemOrd(ids[0], String(b.dir), Number(b.pos) || 0); break;
    case 'source.set': {
      const r = S('SELECT * FROM sources WHERE chat=?').get(String(b.chat));
      if (!r) throw new Error('Source nahi mila');
      S('UPDATE sources SET status=? WHERE chat=?').run(b.on ? 'on' : 'off', r.chat);
      break;
    }
    case 'hub.save': return { hub: hubSave(b) };
    case 'bot.save': return { bot: botSave(b) };
    case 'bot.del': botDel(String(b.id || '')); break;
    case 'conn.move': return connectChat(String(b.chat), String(b.hub), { by: 0, bot: b.bot ? String(b.bot) : undefined, force: true });
    case 'conn.set': return connectChat(String(b.chat), String(b.hub), { name: b.name ? String(b.name) : undefined, force: b.force === true });
    case 'hub.del': {
      const slug = String(b.slug || '');
      if (slug === 'bwa') throw new Error('bwa delete nahi hota');
      if (!hubGet(slug)) throw new Error('Hub nahi mila');
      if (S('SELECT 1 x FROM nodes WHERE parent IS NULL AND hub=?').get(slug)) throw new Error('Is hub me courses hain, pehle unhe hatao/move karo');
      kvSet('hubs', hubsAll().filter((x) => x.slug !== slug));
      break;
    }
    case 'node.hub': {
      const n = getNode(ids[0]);
      const hub = String(b.hub || '');
      if (!n || n.parent) throw new Error('Sirf course (root) ka hub badal sakte hain');
      if (!hubGet(hub)) throw new Error('Hub nahi mila');
      S('UPDATE nodes SET hub=? WHERE id=?').run(hub === 'bwa' ? null : hub, n.id);
      break;
    }
    case 'slot.bind': {
      // teacher slot: a source chat (the teacher's bot posts here) -> a place inside a hub; its videos publish there automatically
      const r = S('SELECT * FROM sources WHERE chat=?').get(String(b.chat));
      if (!r) throw new Error('Source nahi mila (pehle source add karo)');
      const hub = String(b.hub || '');
      if (!hubGet(hub)) throw new Error('Hub nahi mila');
      const teacher = String(b.teacher ?? '').replace(/[\u0000-\u001f<>]+/g, ' ').trim().slice(0, 60);
      let target = b.target ? String(b.target) : '';
      if (target) {
        if (!getNode(target)) throw new Error('Target nahi mila');
        if (hubOfNode(target) !== hub) throw new Error('Target is hub ka nahi hai');
      } else {
        const id = createNode(null, String(b.name || teacher || r.title || 'Course'));
        S('UPDATE nodes SET hub=? WHERE id=?').run(hub === 'bwa' ? null : hub, id);
        target = id;
      }
      S('UPDATE sources SET map=?, teacher=? WHERE chat=?').run(target, teacher || null, r.chat);
      if (b.on !== undefined) S('UPDATE sources SET status=? WHERE chat=?').run(b.on ? 'on' : 'off', r.chat);
      return { target };
    }
    case 'source.map': S('UPDATE sources SET map=? WHERE chat=?').run(b.target ? String(b.target) : null, String(b.chat)); break;
    case 'source.forget': S("DELETE FROM sources WHERE chat=?").run(String(b.chat)); break;
    case 'dup.scan': { const all = dupScan(); return { dups: all.slice(0, 300), total: all.length, on: dupAutoOn() }; }
    case 'dup.apply': {
      // hide (never delete) the newer copy of each listed pair; only pairs the scan still confirms
      const want = new Set(ids);
      const onlyRule = b.rule ? String(b.rule) : '';
      const found = dupScan().filter((d: any) => (!want.size || want.has(d.id)) && (!onlyRule || d.rule === onlyRule));
      for (const d of found) {
        S('UPDATE items SET hidden=1 WHERE id=?').run(d.id);
        dupLog('hide', { item: d.id, orig: d.orig.id, title: d.t, rule: d.rule });
      }
      audit(`dup hide ${found.length}`);
      return { hidden: found.map((d: any) => ({ id: d.id, t: d.t, orig: d.orig.t, rule: d.rule })) };
    }
    case 'dup.list': {
      const rows = S('SELECT * FROM dups ORDER BY id DESC LIMIT 300').all() as any[];
      const t = (id: string) => { const r: any = id ? S('SELECT title,folder FROM items WHERE id=?').get(id) : null; return r ? { t: r.title, where: pathOf(r.folder).map((n: any) => n.name).join(' › ') } : null; };
      return { on: dupAutoOn(), rows: rows.map((r) => ({ ...r, origInfo: t(r.orig) })) };
    }
    case 'dup.undo': {
      const r: any = S('SELECT * FROM dups WHERE id=?').get(Number(b.dupId));
      if (!r) throw new Error('Not found');
      if (r.kind === 'hide' && r.item) S('UPDATE items SET hidden=0 WHERE id=?').run(r.item);
      if (r.kind === 'skip' && r.chat && r.msg != null) {
        // re-queue that post once with the duplicate check bypassed
        const q: any = S('SELECT * FROM queue WHERE chat=? AND msg=?').get(String(r.chat), Number(r.msg));
        if (q) {
          const pl = JSON.parse(q.payload); pl.noDup = 1;
          S("UPDATE queue SET state='q', tries=0, next_at=0, err=NULL, payload=? WHERE id=?").run(JSON.stringify(pl), q.id);
          setTimeout(kick, 10);
        }
      }
      S('UPDATE dups SET undone=1 WHERE id=?').run(r.id);
      audit(`dup undo ${r.id}`);
      break;
    }
    case 'settings': {
      const c: any = siteCfg();
      const v = b.set || {};
      for (const k of Object.keys(SITE_DEFAULT)) {
        if (!(k in v)) continue;
        const def = (SITE_DEFAULT as any)[k];
        c[k] = typeof def === 'boolean' ? !!v[k] : String(v[k] ?? '').slice(0, k === 'notice' || k === 'maintMsg' || k === 'gateMsg' ? 400 : 300);
      }
      if (!c.name) c.name = 'Rojgar Bull';
      kvSet('site', c);
      return { site: c };
    }
    case 'item.desc': S('UPDATE items SET descr=? WHERE id=?').run(String(b.descr || '').slice(0, 2000) || null, ids[0]); break;
    case 'slide.save': {
      const all = slides(true);
      const sl = b.slide || {};
      const x = { id: sl.id || rid('b'), img: String(sl.img || '').slice(0, 500), title: String(sl.title || '').slice(0, 120), course: sl.course || null, url: String(sl.url || '').slice(0, 500), on: sl.on !== false };
      if (!x.img) throw new Error('Image do (upload ya URL)');
      const i = all.findIndex((y: any) => y.id === x.id);
      if (i >= 0) all[i] = x; else all.push(x);
      kvSet('slides', all);
      return { slides: all };
    }
    case 'slide.delete': kvSet('slides', slides(true).filter((y: any) => y.id !== b.sid)); break;
    case 'slide.order': {
      const all = slides(true);
      const i = all.findIndex((y: any) => y.id === b.sid);
      const j = b.dir === 'up' ? i - 1 : i + 1;
      if (i >= 0 && j >= 0 && j < all.length) { const [x] = all.splice(i, 1); all.splice(j, 0, x); kvSet('slides', all); }
      break;
    }
    case 'site.clear': {
      if (b.confirm !== 'DELETE ALL') return { needConfirm: true, items: S('SELECT count(*) c FROM items WHERE removed=0').get().c };
      const n = S('UPDATE items SET removed=1 WHERE removed=0').run().changes;
      return { removedItems: n };
    }
    default: throw new Error('unknown op');
  }
  return {};
}
async function resolveChatInput(input: string): Promise<any> {
  let s = String(input || '').trim();
  let m = s.match(/t\.me\/c\/(\d+)/i);
  if (m) s = '-100' + m[1];
  m = s.match(/t\.me\/([A-Za-z0-9_]{4,})/i);
  if (m && !/^(c|joinchat|\+)/i.test(m[1])) s = '@' + m[1];
  if (/^[A-Za-z][A-Za-z0-9_]{3,}$/.test(s)) s = '@' + s;
  if (!/^(@[A-Za-z0-9_]{4,}|-?\d{5,})$/.test(s)) throw new Error('@username, t.me link ya -100… id do');
  const r = await bot('getChat', { chat_id: s });
  if (!r.ok) throw new Error('Bot is chat ko nahi dekh pa raha — pehle bot ko wahan admin banao');
  return r.result;
}
function registerAdmin(app: any) {
  const A = (fn: (req: any, res: any) => any) => async (req: any, res: any) => {
    if (!D.requireAdmin(req, res)) return;
    try {
      const out = await fn(req, res);
      if (!res.headersSent) res.json({ ok: true, ...(out || {}) });
    } catch (e: any) {
      if (!res.headersSent) res.status(400).json({ ok: false, error: String(e?.message || e) });
    }
  };
  // hub-v18: MAIN admin Stats = the hub status board (per-hub live state + counts). Direct SQL only —
  // no cached() trees, so a fresh import shows up immediately and tests can seed without cache flushes.
  const perHubStats = () => {
    const roots = nodeKids(null);
    const hubOfFolder = new Map<string, string>();
    const walk = (id: string | null, hub: string) => { for (const n of nodeKids(id)) { const h = id === null ? String((n as any).hub || 'bwa') : hub; hubOfFolder.set(n.id, h); walk(n.id, h); } };
    walk(null, 'bwa');
    const agg = new Map<string, { n: number; pdf: number; lastAt: number }>();
    for (const r of S('SELECT folder, kind, count(*) c, max(created) m FROM items WHERE removed=0 AND folder IS NOT NULL GROUP BY folder, kind').all() as any[]) {
      const h = hubOfFolder.get(String(r.folder)) || 'bwa';
      const a = agg.get(h) || { n: 0, pdf: 0, lastAt: 0 };
      a.n += Number(r.c) || 0; if (r.kind === 'p') a.pdf += Number(r.c) || 0; a.lastAt = Math.max(a.lastAt, Number(r.m) || 0);
      agg.set(h, a);
    }
    const srcAgg = new Map<string, { on: number; total: number }>();
    for (const r of S('SELECT chat, status FROM sources').all() as any[]) {
      const h = connHubOf(String(r.chat)) || 'bwa';
      const a = srcAgg.get(h) || { on: 0, total: 0 };
      a.total++; if (r.status === 'on') a.on++;
      srcAgg.set(h, a);
    }
    const siteBase = String(process.env.PP_HUB_BASE || '').replace(/^\./, '').trim();
    const adminMain = adminMainHosts()[0] || '';
    return hubsAll().map((h) => {
      const a = agg.get(h.slug) || { n: 0, pdf: 0, lastAt: 0 };
      const sa = srcAgg.get(h.slug) || { on: 0, total: 0 };
      const courses = roots.filter((c: any) => String((c as any).hub || 'bwa') === h.slug);
      return { slug: h.slug, title: h.title || (h.slug === 'bwa' ? 'Berojgar With Aarav' : h.slug), icon: h.icon || '', visible: h.visible !== false,
        courses: courses.length, hiddenCourses: courses.filter((c: any) => c.hidden).length,
        videos: a.n - a.pdf, pdfs: a.pdf, lastAt: a.lastAt || null, srcOn: sa.on, srcTotal: sa.total,
        site: siteBase ? h.slug + '.' + siteBase : '', admin: adminMain ? h.slug + '.' + adminMain : '' };
    });
  };
  app.get('/api/admin/v2/overview', A((req: any) => {
    const s = statsLine();
    const scope = adminScope(req); // hub-v18: hub admins देखें सिर्फ़ अपना hub; MAIN को hub board (perHub)
    const roots = scope ? nodeKids(null).filter((c: any) => String((c as any).hub || 'bwa') === scope) : nodeKids(null);
    let recentRows = S('SELECT * FROM items WHERE removed=0 ORDER BY created DESC LIMIT 200').all() as any[];
    if (scope) { const keep = hubNodeIds(scope); recentRows = recentRows.filter((r) => r.folder && keep.has(String(r.folder))); }
    recentRows = recentRows.slice(0, 8);
    return {
      stats: { ...s, unplaced: S('SELECT count(*) c FROM items WHERE folder IS NULL AND removed=0').get().c, removed: S('SELECT count(*) c FROM items WHERE removed=1').get().c, errors: S("SELECT count(*) c FROM queue WHERE state='err'").get().c },
      site: siteCfg(),
      slides: slides(true),
      perHub: scope ? undefined : perHubStats(),
      perCourse: roots.map((c: any) => ({ id: c.id, name: c.name, hidden: !!c.hidden, acode: c.acode || '', n: adminCountUnder(c.id) })),
      recent: recentRows.map((r: any) => ({ ...aItem(r), where: pathOf(r.folder).map((x: any) => x.name).join(' › ') })),
      queue: S('SELECT state, count(*) c FROM queue GROUP BY state').all(),
      floodWaitS: Math.max(0, Math.round((floodUntil - now()) / 1000)),
      bak: kvGet('bak', null),
    };
  }));
  app.get('/api/admin/v2/node', A((req: any) => {
    const scope = adminScope(req);
    const id = req.query.id ? String(req.query.id) : null;
    const n = id ? getNode(id) : null;
    if (id && !n) throw new Error('nahi mila');
    if (scope && n && hubOfNode(n.id) !== scope) throw new Error('nahi mila');
    let kids = nodeKids(id);
    if (scope && !id) kids = kids.filter((c: any) => String((c as any).hub || 'bwa') === scope);
    return { node: n ? aNode(n) : null, path: id ? pathOf(id).map((x: any) => ({ id: x.id, name: stripOrderNo(x.name), kind: x.kind })) : [], children: kids.map(aNode) };
  }));
  app.get('/api/admin/v2/items', A((req: any) => {
    const scope = adminScope(req);
    const ids = scope ? hubNodeIds(scope) : null;
    const p = Math.max(0, Number(req.query.p) || 0);
    const qs = String(req.query.q || '').trim();
    const removed = req.query.removed === '1' ? 1 : 0;
    let rows: any[];
    let total = 0;
    if (qs) {
      const match = qs.toLowerCase().replace(/["*():^]/g, ' ').split(/\s+/).filter(Boolean).slice(0, 6).map((t) => `"${t}"*`).join(' ');
      try {
        rows = S('SELECT i.* FROM items i WHERE i.rowid IN (SELECT rowid FROM items_fts WHERE items_fts MATCH ? ORDER BY rowid DESC LIMIT ?) AND i.removed=? ORDER BY i.rowid DESC LIMIT ? OFFSET ?').all(match, (p + 3) * PAGE * 2, removed, PAGE + 1, p * PAGE);
      } catch { rows = []; }
    } else if (req.query.folder) {
      rows = S('SELECT * FROM items WHERE folder=? AND removed=? ORDER BY ord LIMIT ? OFFSET ?').all(String(req.query.folder), removed, PAGE + 1, p * PAGE);
      total = S('SELECT count(*) c FROM items WHERE folder=? AND removed=?').get(String(req.query.folder), removed).c;
    } else if (req.query.src) {
      rows = S('SELECT * FROM items WHERE src=? AND removed=? ORDER BY created DESC LIMIT ? OFFSET ?').all(String(req.query.src), removed, PAGE + 1, p * PAGE);
      total = S('SELECT count(*) c FROM items WHERE src=? AND removed=?').get(String(req.query.src), removed).c;
    } else {
      rows = S('SELECT * FROM items WHERE removed=? ORDER BY created DESC LIMIT ? OFFSET ?').all(removed, PAGE + 1, p * PAGE);
      total = S('SELECT count(*) c FROM items WHERE removed=?').get(removed).c;
    }
    if (ids) {
      rows = rows.filter((r) => ids.has(String(r.folder)));
      const inSql = [...ids].map(() => '?').join(',');
      total = inSql ? S(`SELECT count(*) c FROM items WHERE removed=? AND folder IN (${inSql})`).get(removed, ...ids).c : 0;
    }
    return {
      p, more: rows.length > PAGE, total,
      items: rows.slice(0, PAGE).map((r) => ({ ...aItem(r), where: qs || !req.query.folder ? pathOf(r.folder).map((x: any) => x.name).join(' › ') : undefined })),
    };
  }));
  app.get('/api/admin/v2/folders', A((req: any) => {
    // flat list for "move to" pickers
    const scope = adminScope(req);
    const out: any[] = [];
    const walk = (parent: string | null, pre: string) => {
      for (const n of nodeKids(parent)) {
        if (scope && parent === null && String((n as any).hub || 'bwa') !== scope) continue;
        const label = pre ? pre + ' › ' + n.name : n.name;
        out.push({ id: n.id, kind: n.kind, label });
        if (n.kind !== 'folder') walk(n.id, label);
      }
    };
    walk(null, '');
    return { nodes: out };
  }));
  let chain: Promise<any> = Promise.resolve();
  app.post('/api/admin/v2/op', (req: any, res: any) => {
    if (!D.requireAdmin(req, res)) return;
    // hub-v12: a hub's own admin may only touch its own hub's content; global-only ops stay in the MAIN admin.
    const scope = adminScope(req);
    if (scope) {
      const b = req.body || {}; const opName = String(b.op || '');
      const no = () => res.status(403).json({ ok: false, error: 'Ye sirf MAIN admin se hoga' });
      if (opName === 'hub.save' || opName === 'hub.del' || opName.startsWith('bot.')) return no();
      if (opName === 'conn.set' || opName === 'conn.move') { if (String(b.hub || '') !== scope) return no(); }
      else if (opName === 'node.create') { if (b.parent && hubOfNode(String(b.parent)) !== scope) return no(); if (!b.parent) b.hub = scope; }
      else if (opName.startsWith('node.')) { if (b.id && hubOfNode(String(b.id)) !== scope) return no(); }
      else if (opName.startsWith('item.')) {
        const iids: string[] = Array.isArray(b.ids) ? b.ids.map(String) : b.id ? [String(b.id)] : [];
        for (const iid of iids) { const it = S('SELECT folder FROM items WHERE id=?').get(iid); if (it && hubOfNode(String(it.folder)) !== scope) return no(); }
        if (opName === 'item.move' && b.folder && hubOfNode(String(b.folder)) !== scope) return no();
      } else if (opName.startsWith('source.')) {
        const r = b.chat ? S('SELECT * FROM sources WHERE chat=?').get(String(b.chat)) : null;
        if (r && hubOfSource(r) !== scope) return no();
        if (opName === 'source.map' && b.target && hubOfNode(String(b.target)) !== scope) return no();
      }
    }
    chain = chain.catch(() => {}).then(() => {
      try {
        db.exec('BEGIN');
        let out: any;
        try { out = doOp(req.body || {}); db.exec('COMMIT'); } catch (e) { db.exec('ROLLBACK'); throw e; }
        touch();
        audit('op ' + String(req.body?.op) + ' ' + JSON.stringify(req.body).slice(0, 200));
        res.json({ ok: true, ...(out || {}) });
      } catch (e: any) {
        res.status(400).json({ ok: false, error: String(e?.message || e) });
      }
    });
  });
  app.get('/api/admin/v2/sources', A((req: any) => {
    const scope = adminScope(req);
    let rows = S('SELECT * FROM sources ORDER BY added').all();
    if (scope) rows = rows.filter((r: any) => hubOfSource(r) === scope);
    const storage = String(D.storageChat());
    const known = S("SELECT * FROM known_chats WHERE type<>'private' ORDER BY at DESC LIMIT 50").all()
      .filter((k: any) => !rows.some((r: any) => r.chat === k.chat) && k.status !== 'left' && k.chat !== storage);
    return {
      sources: rows.map((r: any) => ({
        chat: r.chat, title: r.title, type: r.type, status: r.status, map: r.map, teacher: r.teacher || '', hub: r.map && getNode(r.map) ? hubOfNode(r.map) : '', mapLabel: r.map ? pathOf(r.map).map((x: any) => x.name).join(' › ') : '',
        items: S('SELECT count(*) c FROM items WHERE src=? AND removed=0').get(r.chat).c,
        queued: S("SELECT count(*) c FROM queue WHERE chat=? AND state='q'").get(r.chat).c,
        errors: S("SELECT count(*) c FROM queue WHERE chat=? AND state='err'").get(r.chat).c,
        lastErr: S("SELECT err FROM queue WHERE chat=? AND state='err' ORDER BY id DESC LIMIT 1").get(r.chat)?.err || '',
        seen: r.seen, added: r.added, storage: r.chat === storage,
        imp: (() => { const i: any = userbotSystem?.importStatus(r.chat); return i ? { running: i.state === 'queued' || i.state === 'running', found: i.found, scanned: i.scanned, total: i.total, err: i.err || '' } : null; })(),
      })),
      known: known.map((k: any) => ({ chat: k.chat, title: k.title, type: k.type })),
      storage: { chat: storage, title: S('SELECT title FROM known_chats WHERE chat=?').get(storage)?.title || 'Storage' },
    };
  }));
  app.get('/api/admin/v2/hubs', A(() => {
    const slots = S('SELECT * FROM sources').all().filter((r: any) => r.map && getNode(r.map));
    return {
      hubs: hubsAll().map((h) => ({
        ...h, logo: hubImgUrl(h, 'logo') || '', banner: hubImgUrl(h, 'banner') || '', videos: nodeKids(null).filter((c: any) => String(c.hub || 'bwa') === h.slug).reduce((a: number, c: any) => a + countUnder(c.id), 0),
        courses: nodeKids(null).filter((c: any) => String(c.hub || 'bwa') === h.slug).map((c: any) => ({ id: c.id, name: stripOrderNo(c.name), hidden: !!c.hidden, n: countUnder(c.id) })),
        slots: slots.filter((r: any) => hubOfNode(r.map) === h.slug).map((r: any) => ({ chat: r.chat, title: r.title, status: r.status, teacher: r.teacher || '', map: r.map, mapLabel: pathOf(r.map).map((x: any) => x.name).join(' › ') })),
      })),
      layouts: HUB_LAYOUTS,
    };
  }));
  // ---- hub images (small uploaded logo/banner kept as data URLs in the hub config) ----
  app.get('/api/v2/hub-img/:slug/:kind', (req: any, res: any) => {
    const h = hubGet(String(req.params.slug)); const kind = req.params.kind === 'banner' ? 'banner' : req.params.kind === 'logo' ? 'logo' : '';
    const v = h && kind ? String(h[kind] || '') : '';
    if (!v) return res.status(404).end();
    if (/^https?:/i.test(v)) return res.redirect(302, v);
    const m = /^data:(image\/(?:png|jpe?g|webp|gif));base64,(.+)$/.exec(v);
    if (!m) return res.status(404).end();
    res.setHeader('Content-Type', m[1]); res.setHeader('Cache-Control', 'public, max-age=86400'); res.setHeader('X-Content-Type-Options', 'nosniff');
    res.end(Buffer.from(m[2], 'base64'));
  });
  // ---- admin: bots, connections, calls (reads; writes go through /api/admin/v2/op: bot.save bot.del conn.set conn.move source.set source.forget) ----
  app.get('/api/admin/v2/bots', A(() => ({ bots: botsAll().map((b) => ({ ...b, depth: botDepth(b.id) })), kinds: BOT_KINDS, hubs: hubsAll().map((h) => ({ slug: h.slug, title: h.title || (h.slug === 'bwa' ? 'Berojgar With Aarav' : h.slug) })), apiKeySet: String(process.env.PP_BOT_API_KEY || '').trim().length >= 16 })));
  app.get('/api/admin/v2/connections', A((req: any) => {
    const scope = adminScope(req);
    return { connections: connList().filter((c: any) => !scope || c.hub === scope), hubs: hubsAll().map((h) => ({ slug: h.slug, title: h.title || (h.slug === 'bwa' ? 'Berojgar With Aarav' : h.slug) })) };
  }));
  app.get('/api/admin/v2/calls', A(() => ({ calls: callsAll().slice(-200).reverse() })));
  // ---- bot-facing API (header x-bot-key = PP_BOT_API_KEY; 404 when that env is not set) ----
  const BA = (fn: (req: any) => any) => async (req: any, res: any) => {
    if (!botApiOk(req)) return res.status(String(process.env.PP_BOT_API_KEY || '').trim().length >= 16 ? 403 : 404).json({ ok: false, error: 'forbidden' });
    res.setHeader('Cache-Control', 'no-store');
    try { const out = await fn(req); res.json({ ok: true, ...(out || {}) }); } catch (e: any) { res.status(400).json({ ok: false, error: String(e?.message || e).slice(0, 200) }); }
  };
  const botOf = (req: any) => { const b = botGet(String(req.body?.botId || '').toLowerCase()); if (!b) throw new Error('unknown_bot'); if (b.status === 'off') throw new Error('bot_off'); return b; };
  const hubChoices = () => hubsAll().filter((h) => h.visible !== false).map((h) => ({ slug: h.slug, title: h.title || (h.slug === 'bwa' ? 'Berojgar With Aarav' : h.slug) }));
  app.get('/api/bot/v2/hubs', BA(() => ({ hubs: hubChoices() })));
  app.post('/api/bot/v2/chat-added', BA((req: any) => {
    const bot = botOf(req); const chat = String(req.body?.chat || ''); if (!/^-?\d{5,20}$/.test(chat)) throw new Error('bad_chat');
    const title = String(req.body?.title || chat).slice(0, 120), type = String(req.body?.type || '').slice(0, 20);
    S(`INSERT INTO known_chats(chat,title,type,status,by,at) VALUES(?,?,?,?,?,?) ON CONFLICT(chat) DO UPDATE SET title=excluded.title, type=excluded.type, at=excluded.at`).run(chat, title, type, null, Number(req.body?.by) || null, now());
    const cur = connHubOf(chat);
    if (cur && (S('SELECT 1 x FROM sources WHERE chat=?').get(chat) || connAll()[chat])) return { state: 'connected', hub: cur };
    if (bot.hub && hubGet(bot.hub)) { const r = connectChat(chat, bot.hub, { title, type, by: Number(req.body?.by) || 0, bot: bot.id }); return { state: 'connected', hub: r.hub, auto: true }; }
    return { state: 'choose', hubs: hubChoices(), text: 'Is group/channel ki videos kis hub me jaayein?' };
  }));
  app.post('/api/bot/v2/choose-hub', BA((req: any) => {
    const bot = botOf(req); const chat = String(req.body?.chat || ''); const hub = String(req.body?.hub || '').toLowerCase();
    if (!/^-?\d{5,20}$/.test(chat)) throw new Error('bad_chat');
    const h = hubGet(hub); if (!h || h.visible === false) throw new Error('hub_unavailable');
    const r = connectChat(chat, hub, { by: Number(req.body?.by) || 0, bot: bot.id, name: req.body?.name ? String(req.body.name).slice(0, 60) : undefined });
    return { state: 'connected', hub: r.hub };
  }));
  app.post('/api/bot/v2/ingest', BA((req: any) => {
    const bot = botOf(req); const chat = String(req.body?.chat || ''); const msg = req.body?.message;
    if (!/^-?\d{5,20}$/.test(chat) || !msg || typeof msg !== 'object') throw new Error('bad_request');
    const hub = connHubOf(chat); if (!hub) throw new Error('not_connected');
    const src: any = S('SELECT * FROM sources WHERE chat=?').get(chat); if (!src || src.status !== 'on') throw new Error('connection_off');
    const mid = Number(msg.message_id); if (!Number.isFinite(mid) || mid <= 0) throw new Error('bad_message_id');
    const media: any = mediaOf({ ...msg, chat: { id: chat, type: String(src.type || '') } });
    if (!media) return { queued: false, reason: 'no_media' };
    const stg = Number(req.body?.storageMessageId) || 0;
    enqueue(chat, mid, stg ? { ...media, fid: '', stg } : media, String(msg.caption || ''));
    return { queued: true, hub, bot: bot.id };
  }));
  app.post('/api/bot/v2/call', BA((req: any) => {
    const bot = botOf(req); const text = String(req.body?.text || '').replace(/[\u0000-\u001f<>]+/g, ' ').trim().slice(0, 500); if (!text) throw new Error('text chahiye');
    let to = bot.parent; while (to && botGet(to) && botGet(to).kind === 'helper' && botGet(to).status === 'off') to = botGet(to).parent;
    if (!to) { const m = botsAll().find((x) => x.kind === 'main'); to = m ? m.id : ''; }
    if (!to) throw new Error('no_admin_bot');
    const id = rid('c'); const list = callsAll(); list.push({ id, from: bot.id, to, chat: String(req.body?.chat || ''), text, at: now(), status: 'open' });
    kvSet('calls', list.slice(-500)); touchSoft();
    return { id, to };
  }));
  app.post('/api/bot/v2/calls', BA((req: any) => {
    const bot = botOf(req);
    const sub = new Set<string>([bot.id]); for (let k = 0; k < 6; k++) for (const x of botsAll()) if (sub.has(x.parent)) sub.add(x.id); // a bot sees calls to it; main sees every call
    const all = bot.kind === 'main';
    return { calls: callsAll().filter((c) => c.status === (req.body?.status === 'done' ? 'done' : 'open') && (all || c.to === bot.id)).slice(-100) };
  }));
  app.post('/api/bot/v2/call/done', BA((req: any) => {
    const bot = botOf(req); const list = callsAll(); const c = list.find((x) => x.id === String(req.body?.id || ''));
    if (!c) throw new Error('call nahi mila'); if (bot.kind !== 'main' && c.to !== bot.id) throw new Error('forbidden');
    c.status = 'done'; c.done = now(); kvSet('calls', list); touchSoft(); return {};
  }));
  app.post('/api/admin/v2/source/add', A(async (req: any) => {
    const b = req.body || {};
    const chat = b.chat ? (await bot('getChat', { chat_id: String(b.chat) })).result : await resolveChatInput(b.input);
    if (!chat) throw new Error('Chat nahi mila — bot ko wahan admin banao');
    const me = await bot('getMe', {});
    const mem = await bot('getChatMember', { chat_id: chat.id, user_id: me.result?.id });
    const st = String(mem.result?.status || '');
    if (!(st === 'administrator' || st === 'creator' || (st === 'member' && chat.type !== 'channel')))
      throw new Error('Bot is chat me admin nahi hai — pehle admin banao, phir add karo');
    noteChat(chat, st);
    addSource(chat, [...D.ownerIds()][0] || 0, 'on');
    audit('source-add(admin) ' + chat.id);
    return { chat: String(chat.id), title: chat.title };
  }));
  app.get('/api/admin/v2/imports', A(() => ({
    imports: (userbotSystem?.importStatus() as any[] || []).map((r: any) => ({ chat: r.chat_id, title: r.title, state: r.state, scanned: r.scanned, found: r.found, total: r.total,
      pct: r.total ? Math.min(100, Math.round((r.scanned / r.total) * 1000) / 10) : null, err: r.err || '', startedAt: r.started_at, updatedAt: r.updated_at, doneAt: r.done_at || null,
      listed: S('SELECT count(*) c FROM items WHERE src=? AND removed=0').get(r.chat_id).c, waiting: S("SELECT count(*) c FROM queue WHERE chat=? AND state='q'").get(r.chat_id).c })),
    master: (kvGet('master_backup', []) || []).map(String), queue: S('SELECT state, count(*) c FROM queue GROUP BY state').all(),
  })));
  app.post('/api/admin/v2/master-backup', A(async (req: any) => {
    const b = req.body || {};
    const chat = b.chat ? (await bot('getChat', { chat_id: String(b.chat) })).result : await resolveChatInput(b.input);
    if (!chat) throw new Error('Chat nahi mila — bot ko wahan admin banao');
    const r = startMasterImport(chat, [...D.ownerIds()][0] || 0);
    if (!r.startsWith('Started') && !r.startsWith('Already')) throw new Error(r);
    audit('master-backup(admin) ' + chat.id);
    return { chat: String(chat.id), title: chat.title, message: r };
  }));
  app.post('/api/admin/v2/source/import', A((req: any) => {
    const chat = String(req.body?.chat || '');
    const r = S('SELECT * FROM sources WHERE chat=?').get(chat);
    if (!r) throw new Error('Source nahi mila');
    if (r.type === 'private') throw new Error('Bot inbox ki history nahi hoti');
    const started = userbotSystem?.startImport(chat, String(r.title || '')) || 'Old video reading is not available.';
    if (!started.startsWith('Started')) throw new Error(started);
    return { message: started };
  }));
  app.get('/api/admin/v2/queue', A(() => ({
    counts: S('SELECT state, count(*) c FROM queue GROUP BY state').all(),
    errors: S("SELECT q.chat, q.msg, q.err, q.tries, s.title FROM queue q LEFT JOIN sources s ON s.chat=q.chat WHERE q.state='err' ORDER BY q.id DESC LIMIT 20").all(),
    stats, floodWaitS: Math.max(0, Math.round((floodUntil - now()) / 1000)),
  })));
  app.post('/api/admin/v2/queue/retry', A(() => {
    const n = S("UPDATE queue SET state='q', tries=0, next_at=0 WHERE state='err'").run().changes;
    kick();
    return { retried: n };
  }));
  // hub-v19: dup-review requeue — specific rows phir se, heuristic dup-skip ke baghair (noDup). SAME file (fuid)
  // phir bhi hard-blocked hai (pehle ka fuid check + UNIQUE), isliye asli duplicate kabhi nahi banta.
  app.post('/api/admin/v2/queue/reimport', A((req: any) => {
    const chat = String(req.body?.chat || '');
    const msgs = (Array.isArray(req.body?.msgs) ? req.body.msgs : []).map((x: any) => Number(x)).filter((x: number) => Number.isFinite(x) && x > 0).slice(0, 500);
    if (!chat || !msgs.length) throw new Error('chat + msgs chahiye');
    let n = 0;
    for (const m of msgs) {
      const row = S("SELECT * FROM queue WHERE chat=? AND msg=? AND state IN ('dup','err')").get(chat, m);
      if (!row) continue;
      let p: any = {};
      try { p = JSON.parse(row.payload); } catch { /* keep {} */ }
      p.noDup = 1;
      S("UPDATE queue SET state='q', tries=0, next_at=0, err=NULL, payload=? WHERE id=?").run(JSON.stringify(p), row.id);
      n++;
    }
    if (n) kick();
    audit(`queue reimport ${chat}: ${n} msgs (noDup)`);
    return { requeued: n };
  }));
  // ---- unified bot registry: userbot sessions (pool) — list/add/remove, owner-managed ----
  app.get('/api/admin/v3/userbots', A(() => ({ userbots: (ubPool?.status() || []).map((u: any) => ({ ...u, pin: u.source === 'env' ? (myNodeId() || null) : (ubPin(u.id) || null) })), configured: !!userbotSystem?.configured(), watching: !!userbotSystem?.isWatching(),
    node: myNodeId() || null,
    conn: userbotConnStatus(), // hub-v17: warming/backoff/dead_session visibility for the front boxes
    max: Number((D.readerOptions?.env || process.env).PP_USERBOT_MAX || 4) })));
  app.post('/api/admin/v3/userbots', A(async (req: any) => {
    const env: any = D.readerOptions?.env || process.env;
    if (!pp2Secrets?.available()) throw new Error('Server pe SECRETS_KEY set nahi hai.');
    const sess = String(req.body?.session || '').replace(/\s+/g, '');
    const label = String(req.body?.label || '').slice(0, 80);
    if (!/^[A-Za-z0-9+/_=-]{200,}$/.test(sess) || !sess.startsWith('1')) throw new Error('Ye Telegram session string jaisi nahi lag rahi (1… se shuru, lambi).');
    const list = pp2Secrets.list('userbot_session');
    if (list.some((r: any) => pp2Secrets!.get(r.id) === sess)) throw new Error('Ye session pehle se judi hui hai.');
    const maxUb = Number(env.PP_USERBOT_MAX || 4);
    if (list.length >= maxUb) throw new Error(`Max ${maxUb} userbot sessions — pehle ek hatao.`);
    const nid = pp2Secrets.put('userbot_session', label || 'userbot ' + (list.length + 1), sess, Number(req.ppAdmin?.id || 0));
    if (myNodeId()) kvSet('ub_node:' + nid, myNodeId()); // pin: only this node connects this session
    await refreshUserbots();
    audit('userbot-session-added(admin)');
    return { userbots: ubPool?.status() || [] };
  }));
  app.post('/api/admin/v3/userbots/remove', A(async (req: any) => {
    const env: any = D.readerOptions?.env || process.env;
    const id = String(req.body?.id || '');
    const list = pp2Secrets?.list('userbot_session') || [];
    if (id && id !== 'all') { if (!list.some((r: any) => r.id === id)) throw new Error('Userbot session nahi mili.'); pp2Secrets!.remove(id); S('DELETE FROM kv WHERE k=?').run('ub_node:' + id); }
    else for (const r of list) { pp2Secrets!.remove(r.id); S('DELETE FROM kv WHERE k=?').run('ub_node:' + r.id); }
    await refreshUserbots();
    audit('userbot-session-removed(admin) ' + (id || 'all'));
    return { userbots: ubPool?.status() || [] };
  }));
  // hub-v18: move a stored session's pin to another node ('' = unpinned → the cluster leader connects it). No DB edits by hand.
  app.post('/api/admin/v3/userbots/repin', A(async (req: any) => {
    const id = String(req.body?.id || '');
    const node = String(req.body?.node || '').trim();
    const list = pp2Secrets?.list('userbot_session') || [];
    if (!list.some((r: any) => r.id === id)) throw new Error('Userbot session nahi mili.');
    if (node) kvSet('ub_node:' + id, node); else S('DELETE FROM kv WHERE k=?').run('ub_node:' + id);
    await refreshUserbots();
    audit('userbot-session-repin(admin) ' + id + ' → ' + (node || '(leader)'));
    return { userbots: (ubPool?.status() || []).map((u: any) => ({ ...u, pin: u.source === 'env' ? (myNodeId() || null) : (ubPin(u.id) || null) })) };
  }));
}

// ---------- backups: local + a copy in the storage channel ----------
async function backup(force = false) {
  if (!dirty && !force) return null;
  dirty = false;
  const dir = D.dataPath('pp2bak');
  fs.mkdirSync(dir, { recursive: true });
  const tmp = path.join(dir, 'snap.sqlite');
  try { fs.unlinkSync(tmp); } catch {}
  db.exec(`VACUUM INTO '${tmp.replace(/'/g, "''")}'`);
  const gz = zlib.gzipSync(fs.readFileSync(tmp));
  fs.unlinkSync(tmp);
  const name = `pp2_${new Date().toISOString().replace(/[:.]/g, '-')}.bin`;
  fs.writeFileSync(path.join(dir, name), gz);
  const files = fs.readdirSync(dir).filter((f) => f.startsWith('pp2_')).sort();
  for (const f of files.slice(0, Math.max(0, files.length - 12))) try { fs.unlinkSync(path.join(dir, f)); } catch {}
  let msgId = 0;
  try {
    const fd = new FormData();
    fd.append('chat_id', String(D.storageChat()));
    fd.append('disable_notification', 'true');
    fd.append('document', new Blob([gz]), name);
    const r: any = await (await fetch(`${D.apiRoot}/bot${D.token()}/sendDocument`, { method: 'POST', body: fd })).json();
    if (r.ok) {
      msgId = r.result.message_id;
      const prev = kvGet('bak', null);
      kvSet('bak', { msg: msgId, fid: r.result.document?.file_id, at: now(), name, bytes: gz.length });
      if (prev?.msg) await bot('deleteMessage', { chat_id: D.storageChat(), message_id: prev.msg });
    }
  } catch (e) {
    console.error('[pp2] backup upload', e);
  }
  return { name, bytes: gz.length, msgId };
}

// ---------- setup-key hooks (tests / reset / load test) ----------
function registerHooks(app: any, setupKeyOk: (req: any) => boolean) {
  app.post('/api/_pp2', async (req: any, res: any) => {
    if (!setupKeyOk(req)) return res.status(404).end();
    const b = req.body || {};
    try {
      if (b.action === 'stats') {
        return res.json({ ok: true, counts: {
          items: S('SELECT count(*) c FROM items').get().c, nodes: S('SELECT count(*) c FROM nodes').get().c,
          sources: S('SELECT chat,title,status,map,inbox,last_msg FROM sources').all(), queue: S('SELECT state,count(*) c FROM queue GROUP BY state').all(),
          known: S('SELECT * FROM known_chats').all(), bak: kvGet('bak'), stats, node: process.version } });
      }
      if (b.action === 'reset') {
        db.exec('BEGIN');
        for (const t of ['items', 'nodes', 'sources', 'queue']) db.exec(`DELETE FROM ${t}`);
        if (b.known) db.exec('DELETE FROM known_chats');
        db.exec('COMMIT');
        db.exec("INSERT INTO items_fts(items_fts) VALUES('rebuild')");
        touch();
        audit('RESET');
        return res.json({ ok: true });
      }
      if (b.action === 'sim') {
        // steps: [{at: ms (virtual clock), updates: [...], tick: true}] — status timing runs on a virtual clock
        simArr = [];
        let vt = 1_000_000_000_000;
        const t0 = vt;
        const simCtx: StCtx = { buf: new Map(), last: new Map(), mute: new Map(), clock: () => vt };
        stCtx = simCtx;
        const log: any[] = [];
        try {
          const steps = b.steps || [{ at: 0, updates: b.updates || [] }, { at: 5000, tick: true }];
          for (const st of steps) {
            vt = t0 + Number(st.at || 0);
            const before = simArr.length;
            for (const u of st.updates || []) {
              if (u._hist) { const hm = u._hist; const md = mediaOf(hm.m); if (md) enqueue(String(hm.chat), Number(hm.m.message_id), md, hm.m.caption || '', true); }
              else await pp2HandleUpdate(u);
            }
            await work();
            if (st.tick) await statusTick(!!st.force, simCtx);
            log.push({ at: st.at, sent: simArr.slice(before) });
          }
          return res.json({ ok: true, sent: simArr, steps: log, pending: [...simCtx.buf.entries()].map(([c, x]) => ({ chat: c, n: x.items.length })) });
        } finally {
          simArr = null;
          stCtx = stReal;
        }
      }
      if (b.action === 'simclean') {
        // remove what a sim left behind: rows of the given (fake) chats + empty nodes created since `since`
        const chats: string[] = (b.chats || []).map(String);
        db.exec('BEGIN');
        let it = 0;
        for (const c of chats) {
          it += S('DELETE FROM items WHERE src=?').run(c).changes;
          S('DELETE FROM queue WHERE chat=?').run(c);
          S('DELETE FROM sources WHERE chat=?').run(c);
          S('DELETE FROM known_chats WHERE chat=?').run(c);
          S('DELETE FROM dups WHERE chat=?').run(c);
        }
        S('DELETE FROM dups WHERE item IS NOT NULL AND item NOT IN (SELECT id FROM items)').run();
        S('DELETE FROM dups WHERE orig IS NOT NULL AND orig NOT IN (SELECT id FROM items)').run();
        let nd = 0;
        for (let pass = 0; pass < 4; pass++) {
          for (const n of S('SELECT id FROM nodes WHERE created>=?').all(Number(b.since || now()))) {
            const kids = S('SELECT count(*) c FROM nodes WHERE parent=?').get(n.id).c;
            const its = S('SELECT count(*) c FROM items WHERE folder=?').get(n.id).c;
            if (!kids && !its) { S('DELETE FROM nodes WHERE id=?').run(n.id); nd++; }
          }
        }
        db.exec('COMMIT');
        db.exec("INSERT INTO items_fts(items_fts) VALUES('rebuild')");
        touch();
        return res.json({ ok: true, items: it, nodes: nd });
      }
      if (b.action === 'backup') return res.json({ ok: true, bak: await backup(true) });
      if (b.action === 'seqinfo') {
        // hidden order numbers (setup key only): backfill summary + per-folder order (ids, ord, seq)
        const bf: any = kvGet('seqBackfill1') || null;
        const out: any = { ok: true, backfill: bf ? { ...bf, before: (bf.before || []).length } : null, numbered: S('SELECT count(*) c FROM items WHERE seq IS NOT NULL').get().c };
        if (b.folder) out.items = S('SELECT id, ord, seq, title, removed, hidden FROM items WHERE folder=? ORDER BY ord').all(String(b.folder));
        out.folders = S('SELECT folder, count(*) n, min(seq) lo, max(seq) hi FROM items WHERE seq IS NOT NULL GROUP BY folder').all();
        return res.json(out);
      }
      if (b.action === 'purge') {
        // permanently drop catalog rows that are already REMOVED from the site (e.g. their Telegram post was deleted)
        const ids2: string[] = (b.ids || []).map(String);
        let n = 0;
        for (const id of ids2) n += S('DELETE FROM items WHERE id=? AND removed=1').run(id).changes;
        if (n) { audit(`purge ${n}: ${ids2.join(',').slice(0, 200)}`); touch(); }
        return res.json({ ok: true, purged: n });
      }
      if (b.action === 'itemdates') {
        // read-only: Telegram post time of each catalog row's SOURCE post (MTProto getMessages by id)
        const client = await D.getMtproto();
        if (!client) return res.json({ ok: false, error: 'reader not ready' });
        const rows = S('SELECT id,src,srcmsg,created,removed,hidden,title,folder FROM items WHERE syn IS NOT 1 AND src LIKE ?').all(b.src ? String(b.src) : '-%') as any[];
        const by = new Map<string, any[]>();
        for (const r of rows) { if (!by.has(r.src)) by.set(r.src, []); by.get(r.src)!.push(r); }
        const out: any[] = [];
        for (const [chat, list] of by) {
          for (let i = 0; i < list.length; i += 100) {
            const part = list.slice(i, i + 100);
            let msgs: any[] = [];
            try { msgs = await client.getMessages(chat, { ids: part.map((r) => Number(r.srcmsg)) }); } catch (e: any) { out.push({ chat, err: String(e?.message || e).slice(0, 120) }); continue; }
            const dm = new Map<number, number>();
            for (const m of msgs || []) if (m && m.id && m.date) dm.set(Number(m.id), Number(m.date) * 1000);
            for (const r of part) out.push({ id: r.id, src: chat, msg: r.srcmsg, date: dm.get(Number(r.srcmsg)) || null, created: r.created, removed: r.removed, hidden: r.hidden, t: r.title, f: r.folder });
            await new Promise((ok) => setTimeout(ok, 300));
          }
        }
        return res.json({ ok: true, n: out.length, items: out });
      }
      if (b.action === 'loadtest') {
        const n = Math.min(Number(b.n) || 100000, 300000);
        const t0 = Date.now();
        let course = S("SELECT id FROM nodes WHERE sys='loadtest'").get()?.id;
        if (!course) course = createNode(null, 'ZZ Load Test', { sys: 'loadtest' });
        if (!b.visible) S('UPDATE nodes SET hidden=1 WHERE id=?').run(course);
        const real = S("SELECT schat,smsg,fid,dur,size,mime FROM items WHERE syn IS NOT 1 AND removed=0 AND kind='v' AND dur>0 LIMIT 50").all() as any[];
        const folders: string[] = [];
        const subs = Number(b.subs) || 20, fps = Number(b.fps) || 10; // 200 folders
        for (let s = 0; s < subs; s++) {
          const sid = createNode(course, `LT Subject ${s + 1}`);
          for (let f = 0; f < fps; f++) folders.push(createNode(sid, `LT Folder ${f + 1}`));
        }
        const words = ['Percentage', 'Profit Loss', 'Algebra', 'Geometry', 'History', 'Polity', 'Geography', 'Science', 'Reasoning', 'English', 'Hindi', 'Computer', 'Economy', 'Current Affairs', 'Number System', 'Time Work'];
        const ins = db.prepare(`INSERT INTO items(id,kind,folder,ord,title,dur,size,mime,fuid,fid,schat,smsg,src,created,syn) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,1)`);
        db.exec('BEGIN');
        for (let i = 0; i < n; i++) {
          const f = folders[i % folders.length];
          const rr = real.length ? real[i % real.length] : null;
          ins.run(rid('v'), 'v', f, Math.floor(i / folders.length) + 1, `${words[i % words.length]} Lecture ${i + 1} भाग ${(i % 7) + 1}`, rr ? rr.dur : 600 + (i % 3000), rr ? rr.size : 50000000, rr ? rr.mime || 'video/mp4' : 'video/mp4', 'syn' + i + '_' + t0, rr ? rr.fid || '' : '', rr ? String(rr.schat) : '0', rr ? Number(rr.smsg) : 0, 'syn', t0 - 86400000 * 30 - (n - i) * 1000);
        }
        db.exec('COMMIT');
        touch();
        return res.json({ ok: true, inserted: n, ms: Date.now() - t0, folders: folders.length, sample: folders[0], course });
      }
      if (b.action === 'unload') {
        const t0 = Date.now();
        db.exec('BEGIN');
        const r = S('DELETE FROM items WHERE syn=1').run();
        const course = S("SELECT id FROM nodes WHERE sys='loadtest'").get()?.id;
        if (course) {
          for (const s of S('SELECT id FROM nodes WHERE parent=?').all(course)) S('DELETE FROM nodes WHERE parent=?').run(s.id);
          S('DELETE FROM nodes WHERE parent=?').run(course);
          S('DELETE FROM nodes WHERE id=?').run(course);
        }
        db.exec('COMMIT');
        db.exec("INSERT INTO items_fts(items_fts) VALUES('optimize')");
        touch();
        return res.json({ ok: true, deleted: r.changes, ms: Date.now() - t0 });
      }
      res.status(400).json({ ok: false, error: 'action?' });
    } catch (e: any) {
      try { db.exec('ROLLBACK'); } catch {}
      res.status(500).json({ ok: false, error: String(e?.message || e) });
    }
  });
}

function stageFileKey(media: Video) { return docKey(media.fileId, media.fileUniqueId); }
function stageAlreadyPresent(media: Video) { return !!S('SELECT id FROM items WHERE fuid=? AND removed=0').get(stageFileKey(media)); } // a removed row is not a duplicate: the video can be added again
function stageCatalogAdd(batch: any, m: Video, storage: string, msg: number) {
  if (stageAlreadyPresent(m)) return null;
  S('DELETE FROM items WHERE fuid=? AND removed=1').run(stageFileKey(m)); // re-add of a removed video (same rule as a live re-upload)
  const source = getNode(String(S('SELECT map FROM sources WHERE chat=?').get(batch.chat_id)?.map || ''));
  const cap = parseCaption(m.caption);
  // Same rule as live source posts: the caption (Course / Subject / Topic) decides the place; folders are created once and reused.
  let folder: string;
  try {
    if (cap.course && !(source && hubOfNode(source.id) !== 'bwa')) folder = folderUnder(ensurePath([cap.course, cap.subject || 'General', cap.topic || 'Videos']));
    else if (source) folder = folderUnder(source.id);
    else folder = folderUnder(ensurePath(['Reader Imports','Approved videos','Videos']));
  } catch { folder = folderUnder(ensurePath(['Reader Imports','Approved videos','Videos'])); }
  const max = S('SELECT max(ord) m FROM items WHERE folder=?').get(folder)?.m || 0;
  const id = rid('v');
  S(`INSERT INTO items(id,kind,folder,ord,title,dur,size,mime,w,h,fuid,fid,schat,smsg,src,srcmsg,created,seq)
     VALUES(?,'v',?,?,?,?,?,?,?,?,?,'',?,?,?,?,?,?)`).run(
      id,folder,max+1,m.title,m.duration,m.size,m.mime,m.width,m.height,stageFileKey(m),storage,msg,m.chatId,m.messageId,now(),cap.seq ?? null);
  if (cap.seq != null) resortFolder(folder);
  return id;
}

export function pp2Init(deps: PP2Deps, setupKeyOk: (req: any) => boolean) {
  D = deps;
  openDb();
  const env = deps.readerOptions?.env || process.env;
  const sendMain = async (chat: number, text: string, markup?: any) => {
    const r = await bot('sendMessage', { chat_id: chat, text: text.slice(0, 3900), disable_web_page_preview: true, ...(markup ? { reply_markup: markup } : {}) });
    if (!r?.ok) throw new Error(String(r?.description || 'send failed'));
    return r;
  };
  const tellOwners = async (text: string, markup?: any) => { for (const o of deps.ownerIds()) await sendMain(o, text, markup).catch(() => null); };
  peopleSystem = createPeople({ db, owners: deps.ownerIds, send: sendMain,
    answer: (id, text) => bot('answerCallbackQuery', { callback_query_id: id, text: text.slice(0, 180) }),
    addReader: (b) => readerSystem!.addReader(b),
    setAutoPublish: (on) => readerSystem!.setAutoPublish(on), getAutoPublish: () => readerSystem!.getAutoPublish(),
    gapReport: (c) => readerSystem!.gapReport(c),
    startBackfill: (chat, actor) => userbotSystem!.start(chat, actor) });
  const secrets = createSecrets(db, env);
  pp2Secrets = secrets;
  // userbot session pool: server-env session + owner-added encrypted sessions (reads spread, watcher/stream on primary)
  ubPool = createUserbotPool({ env, max: Number(env.PP_USERBOT_MAX || 4),
    sessions: () => usableUserbotSessions(),
    makeClient: deps.userbotClient ? () => deps.userbotClient!() : undefined });
  try { applyStoredUserbot(); ubPool.reload(); } catch { /* best effort */ }
  userbotSystem = createUserbot({ db, env, notify: (t) => tellOwners(t), makeClient: deps.userbotClient, pool: ubPool,
    botUsername: async () => {
      const fixed = String(deps.botUsername?.() || '').replace(/^@/, ''); if (fixed) return fixed;
      const r = await bot('getMe', {}); const u = String(r?.result?.username || ''); if (!u) throw new Error('bot username unknown'); return u;
    },
    // silent live listing: the userbot only reads new posts in the storage chat and the ON sources, and queues them
    watchChats: () => [String(deps.storageChat()), ...S("SELECT chat FROM sources WHERE status='on'").all().map((r: any) => String(r.chat))],
    pendingQueue: () => { try { return Number(S("SELECT count(*) c FROM queue WHERE state='q'").get()?.c || 0); } catch { return 0; } },
    chatTitle: (chat) => { try { return String(S('SELECT title FROM known_chats WHERE chat=?').get(chat)?.title || S('SELECT title FROM sources WHERE chat=?').get(chat)?.title || ''); } catch { return ''; } },
    lastKnown: (chat) => { try { return Number(S('SELECT max(msg) m FROM queue WHERE chat=?').get(chat)?.m || 0); } catch { return 0; } },
    onPost: (chat, msg, media, caption, hist) => {
      if (Number(msg) > 0) { try { S('UPDATE sources SET last_msg=max(last_msg,?), seen=? WHERE chat=?').run(Number(msg), now(), chat); } catch {} }
      enqueue(chat, Number(msg), media, caption, !!hist);
    } });
  const backfillCallback = async (u: any): Promise<boolean> => {
    const cb = u?.callback_query, data = typeof cb?.data === 'string' ? cb.data : '';
    const m = /^ppb:(old|skip):(-?\d{5,16})$/.exec(data);
    if (!m) return false;
    const user = Number(cb.from?.id);
    const role = peopleSystem!.roleOf(user);
    const ok = (role === 'owner' || role === 'admin') && cb.message?.chat?.type === 'private' && Number(cb.message.chat.id) === user;
    const say = (t: string) => bot('answerCallbackQuery', { callback_query_id: cb.id, text: t.slice(0, 180) });
    if (!ok) { await say('Not allowed'); return true; }
    if (m[1] === 'skip') { await say('Skipped'); return true; }
    const r = userbotSystem!.start(m[2], user);
    await say(r.startsWith('Started') ? 'Started' : 'See message');
    if (!r.startsWith('Started')) await sendMain(user, r).catch(() => null);
    return true;
  };
  // ---- owner-only bot management from the main bot chat: /addhelper, /bots, /rmbot, /setuserbot (tokens never echoed, message deleted) ----
  const pendingSecret = new Map<number, { kind: 'helper' | 'userbot'; label?: string; chats?: string[]; anon?: boolean; exp: number }>();
  const TOKEN_RE = /\b[1-9]\d{5,15}:[A-Za-z0-9_-]{25,80}\b/;
  async function ownerBotsHandle(u: any): Promise<boolean> {
    const m = u?.message;
    if (!m || typeof m.text !== 'string' || m.chat?.type !== 'private') return false;
    const owner = Number(m.from?.id);
    if (!owner || Number(m.chat.id) !== owner || !deps.ownerIds().has(owner)) return false; // only the owner(s); admins and teachers cannot
    const text = m.text.trim();
    const say = (t: string) => sendMain(owner, t).catch(() => null);
    const wipe = () => bot('deleteMessage', { chat_id: owner, message_id: m.message_id }).catch(() => null); // remove the secret from the chat
    const cmd = /^\/(addhelper|bots|rmbot|setuserbot|cancelbot|hubs|hubadd|slot)(?:@[A-Za-z0-9_]+)?(?:\s+([\s\S]*))?$/i.exec(text);
    const pend = pendingSecret.get(owner);
    if (pend && pend.exp < Date.now()) pendingSecret.delete(owner);
    try {
      if (!cmd) {
        const p = pendingSecret.get(owner);
        if (!p) return false;
        // the next message is the secret
        if (p.kind === 'helper') {
          const tk = TOKEN_RE.exec(text)?.[0];
          if (!tk) { await say('Ye bot token jaisa nahi lag raha. Dobara bhejo ya /cancelbot.'); return true; }
          await wipe(); pendingSecret.delete(owner);
          const me = await (deps.readerOptions?.telegram || readerTelegram)(tk, 'getMe', {}).catch(() => null);
          if (!me?.id) { await say('Token Telegram ne accept nahi kiya (galat ya revoke ho chuka). Nayi token ke saath /addhelper dobara chalao.'); return true; }
          const v: any = readerSystem!.addDynamicReader({ label: p.label || me.username, chatIds: p.chats || [], token: tk, by: owner });
          if (p.anon) { /* anonymity flag is a people.ts concept: kept for reader view only */ }
          void readerSystem!.checkAndPoll(v.id).catch(() => null);
          await say(`✅ Helper bot @${me.username} add ho gaya ("${v.label}"). Token encrypted store me hai, chat se delete kar diya. Chats: ${v.chatIds.join(', ')}. Status dekhne ke liye /bots. Bot ko un chats me add/admin karna mat bhulna.`);
          audit('helper-added(chat) ' + v.id);
          return true;
        }
        const sess = text.replace(/\s+/g, '');
        if (!/^[A-Za-z0-9+/_=-]{200,}$/.test(sess) || !sess.startsWith('1')) { await say('Ye Telegram session string jaisi nahi lag rahi (1… se shuru, lambi). Dobara bhejo ya /cancelbot.'); return true; }
        await wipe(); pendingSecret.delete(owner);
        if (!secrets.available()) { await say('Server pe SECRETS_KEY set nahi hai, isliye session store nahi kar sakta.'); return true; }
        const existing = secrets.list('userbot_session');
        if (existing.some((r: any) => secrets.get(r.id) === sess)) { await say('Ye session pehle se judi hui hai. /bots me dekho.'); return true; }
        const maxUb = Number(env.PP_USERBOT_MAX || 4);
        if (existing.length >= maxUb) { await say(`Max ${maxUb} userbot sessions jud sakti hain. Pehle /rmbot userbot:<id> se ek hatao (ids /bots me hain).`); return true; }
        const nid = secrets.put('userbot_session', p.label || 'userbot ' + (existing.length + 1), sess, owner);
        if (myNodeId()) kvSet('ub_node:' + nid, myNodeId()); // pin: only this node connects this session
        await refreshUserbots();
        const miss = (!env.TELEGRAM_API_ID || !env.TELEGRAM_API_HASH);
        await say(miss ? '⚠️ Session store ho gayi, par server env me TELEGRAM_API_ID / TELEGRAM_API_HASH nahi hain, userbot chalu nahi hoga.' : `✅ Userbot session add ho gayi (encrypted), chat se delete kar di. Ab ${secrets.list('userbot_session').length} userbot session(s) — reads in pe split honge. Status: /bots`);
        audit('userbot-session-added(chat)');
        return true;
      }
      const name = cmd[1].toLowerCase(), arg = (cmd[2] || '').trim();
      if (name === 'hubs') {
        const L = hubsAll().map((h: any) => `${h.slug}${h.visible === false ? ' (hidden)' : ''}: ${h.title || 'Berojgar With Aarav (current site)'}`);
        const sl = S('SELECT chat,title,teacher,map,status FROM sources WHERE map IS NOT NULL').all().map((r: any) => `${r.chat} -> ${hubOfNode(r.map)} / ${(getNode(r.map)?.name || '?')}${r.teacher ? ' [' + r.teacher + ']' : ''} ${r.status}`);
        await say(['Hubs:', ...L, '', 'Slots:', ...(sl.length ? sl : ['none']), '', 'Naya hub: /hubadd <slug> <Title>', 'Slot: /slot <source chat id> <hub> <teacher name>'].join('\n'));
        return true;
      }
      if (name === 'hubadd') {
        const hm = /^([a-z0-9-]{1,31})\s+(.{1,40})$/i.exec(arg);
        if (!hm) { await say('Use: /hubadd <slug> <Title>'); return true; }
        doOp({ op: 'hub.save', slug: hm[1], title: hm[2], visible: false }); // hidden until the owner makes it visible
        await say(`Hub ${hm[1].toLowerCase()} bana (abhi hidden, home pe nahi dikhega).`);
        return true;
      }
      if (name === 'slot') {
        const sm = /^(-?\d+)\s+([a-z0-9-]+)\s*(.*)$/i.exec(arg);
        if (!sm) { await say('Use: /slot <source chat id> <hub> <teacher name>'); return true; }
        const r: any = doOp({ op: 'slot.bind', chat: sm[1], hub: sm[2].toLowerCase(), teacher: sm[3], on: true });
        await say(`Slot bound: ${sm[1]} -> hub ${sm[2].toLowerCase()} (node ${r.target}). Is chat ke videos ab wahin auto-publish honge.`);
        audit('slot-bound ' + sm[1] + ' ' + sm[2]);
        return true;
      }
      if (name === 'cancelbot') { pendingSecret.delete(owner); await say('Cancel.'); return true; }
      if (name === 'addhelper') {
        if (!secrets.available()) throw new Error('Server pe SECRETS_KEY set nahi hai (ek baar env me daalo), phir ye kaam karega.');
        const parts = arg.split(/\s+/).filter(Boolean), anon = parts.includes('--anon'), rest = parts.filter((x) => x !== '--anon');
        const tk = TOKEN_RE.exec(arg)?.[0];
        if (tk) { // token in the same message: use it, delete it
          await wipe();
          const clean = rest.filter((x) => x !== tk);
          const [lab, ...chats] = clean; if (!lab || !chats.length) throw new Error('Format: /addhelper <label> <chat id> [more chat ids]  (phir token alag message me)');
          const me = await (deps.readerOptions?.telegram || readerTelegram)(tk, 'getMe', {}).catch(() => null); if (!me?.id) throw new Error('Token Telegram ne accept nahi kiya.');
          const v: any = readerSystem!.addDynamicReader({ label: lab, chatIds: chats, token: tk, by: owner });
          void readerSystem!.checkAndPoll(v.id).catch(() => null);
          await say(`✅ Helper bot @${me.username} add ho gaya ("${v.label}"). Maine aapka message delete kar diya.`); return true;
        }
        const [lab, ...chats] = rest;
        if (!lab || !chats.length) throw new Error('Format: /addhelper <label> <chat id> [more chat ids] [--anon]. Phir bot token ek alag message me bhejo.');
        pendingSecret.set(owner, { kind: 'helper', label: lab.slice(0, 60), chats, anon, exp: Date.now() + 5 * 60_000 });
        await say(`Ab "${lab}" ka bot token bhejo (5 min). Main use encrypt karke rakhunga aur ye message chat se delete kar dunga. Cancel: /cancelbot`);
        return true;
      }
      if (name === 'setuserbot') {
        if (!secrets.available()) throw new Error('Server pe SECRETS_KEY set nahi hai.');
        pendingSecret.set(owner, { kind: 'userbot', label: arg || undefined, exp: Date.now() + 5 * 60_000 });
        await say('Userbot ki Telegram *session string* ek message me bhejo (scripts/userbot-login.mjs se banti hai). Login code ya 2FA password yahan mat bhejo: Telegram chat me bheja code block ho jata hai. Ye string us account ka poora access hai, isliye sirf owner chat me; main use encrypt karke rakhunga aur message delete kar dunga. Nayi session ADD hoti hai (load balancing ke liye multiple chal sakti hain); hatani ho to /rmbot userbot:<id>. Cancel: /cancelbot');
        return true;
      }
      if (name === 'rmbot') {
        const id = arg.split(/\s+/)[0];
        if (id === 'userbot' || id.startsWith('userbot:')) {
          const sid = id.slice(8);
          const list = secrets.list('userbot_session');
          if (sid) {
            if (!list.some((r: any) => r.id === sid)) throw new Error('Userbot session nahi mili. /bots me ids dekho.');
            secrets.remove(sid); S('DELETE FROM kv WHERE k=?').run('ub_node:' + sid);
          } else for (const r of secrets.list('userbot_session')) { secrets.remove(r.id); S('DELETE FROM kv WHERE k=?').run('ub_node:' + r.id); }
          await refreshUserbots();
          await say(sid ? `🗑 Userbot session ${sid} hata di. Ab ${secrets.list('userbot_session').length} session(s).` : 'Saari chat userbot sessions hata di (store se). Server env wali session (agar thi) alag hai.');
          return true;
        }
        const r = readerSystem!.readerList().find((x: any) => x.id === id || x.label.toLowerCase() === id.toLowerCase());
        if (!r) throw new Error('Bot nahi mila. /bots se id dekho.');
        readerSystem!.removeReader(r.id); await say(`🗑 "${r.label}" band kar diya, token store se hata diya. Pehle ki publish hui videos site pe rahengi.`); return true;
      }
      // /bots: live status
      const rl = readerSystem!.readerList();
      const lines = rl.map((r: any) => `${r.status === 'healthy' ? '🟢' : r.status === 'paused' ? '⏸' : '🔴'} ${r.label} [${r.id}] ${r.dynamic ? '(chat se add)' : '(server env)'} — ${r.status}${r.reason ? ' (' + r.reason + ')' : ''}${r.lastOkAt ? ', last ok ' + Math.round((Date.now() - r.lastOkAt) / 1000) + 's pehle' : ''}\n   chats: ${r.chatIds.join(', ')}`);
      const ubIcon = (u: any) => u.state === 'floodwait' ? '⏳' : u.state === 'offline' ? '🔴' : u.busy > 0 ? '🔵' : '🟢';
      const ubLines = (ubPool?.status() || []).map((u: any) => `${ubIcon(u)} Userbot ${u.label}${u.hint ? ' ' + u.hint : ''}${u.source === 'env' ? ' (server env)' : ''} [${u.id}] — ${u.state}${u.floodWaitS ? ` (${u.floodWaitS}s)` : ''}${u.busy ? `, ${u.busy} read${u.busy > 1 ? 's' : ''} chal rahe` : ''}${u.lastErr && u.state !== 'floodwait' ? ` (${String(u.lastErr).slice(0, 60)})` : ''}`);
      await say(['Bots:', ...(lines.length ? lines : ['Koi helper bot nahi.']), '', ...(ubLines.length ? ubLines : ['⚪ Userbot: configured nahi']), userbotSystem?.isWatching() ? '👁 watcher chal raha (primary session)' : '', '', '/addhelper, /rmbot <id|userbot|userbot:id>, /setuserbot [label], /bots'].filter(Boolean).join('\n'));
      return true;
    } catch (e: any) { await say('❌ ' + String(e?.message || 'Nahi hua').slice(0, 300)); return true; }
  }
  readerSystem = createReaderSystem({...deps.readerOptions,db,secrets, touch, app:deps.app, requireOwner:deps.requireOwner, enabled:deps.telegramEnabled,
    catalogAdd:stageCatalogAdd,catalogExists:stageAlreadyPresent, storage:deps.storageChat, owners:deps.ownerIds,mainToken:deps.token,
    autoPublishDefault: String(env.AUTO_PUBLISH || '') === '1',
    extraTargets: (b, courses) => peopleSystem!.extraTargets(b, courses),
    canAct: (user, b, courses) => peopleSystem!.canAct(user, b, courses),
    onMainMessage: async (u) => (await backfillCallback(u)) || (await ownerBotsHandle(u)) || (await peopleSystem!.handle(u)),
    onJoin: (chat, title) => { void tellOwners(`Bot was added to "${title}" (${chat}). Read its old videos too? New videos are picked up live anyway.`,
      { inline_keyboard: [[{ text: 'Read old videos', callback_data: `ppb:old:${chat}` }, { text: 'Skip', callback_data: `ppb:skip:${chat}` }]] }); } });
  if (deps.telegramEnabled && deps.autoJobs!==false) {
    setInterval(()=>{ if (lead()) readerSystem?.tick(); }, 2500).unref();
    setInterval(()=>{ if (lead()) { void userbotSystem?.tick().catch(()=>null); void userbotSystem?.ensureWatch(); } else userbotSystem?.stopWatch(); }, 5000).unref();
  }
  try { backfillSeq(); } catch (e) { console.error('[pp2] order-number backfill', e); }
  registerPublic(deps.app);
  registerAdmin(deps.app);
  registerHooks(deps.app, setupKeyOk);
  if (deps.telegramEnabled && deps.autoJobs!==false) {
    setInterval(() => { if (lead()) kick(); }, 5000).unref();
    // catch-up scan: even if no update/notification reached us, new videos of the storage chat and ON sources are found within ~20 s
    const ubWeak = userbotWeakBox(); // hub-v17: weak front boxes poll Telegram gently — the guard makes idle ticks cheap, these keep busy ticks rare
    setInterval(() => { if (lead() && userbotSystem?.configured()) void userbotSystem.importTick().then((n) => { if (n) kick(); }).catch(() => null); }, Number(process.env.PP_IMPORT_TICK_MS || (ubWeak ? 15000 : 3000))).unref();
    setInterval(() => { if (lead() && userbotSystem?.configured()) void userbotSystem.catchUp().then((n) => { if (n) kick(); }).catch(() => null); }, Number(process.env.PP_CATCHUP_S || (ubWeak ? 60 : 20)) * 1000).unref();
    setInterval(() => lead() && statusTick().catch(() => console.error('[catalog] status failed')), 2000).unref();
    setInterval(() => lead() && backup().catch(() => console.error('[catalog] backup failed')), 20 * 60 * 1000).unref();
    setTimeout(() => { if (lead()) kick(); }, 3000).unref();
  }
  console.log('[pp2] ready', S('SELECT count(*) c FROM items').get().c, 'items');
  return Object.assign(readerSystem as any, { userbot: userbotSystem }) as typeof readerSystem & { userbot: typeof userbotSystem };
}
