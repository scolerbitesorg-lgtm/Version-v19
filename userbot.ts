/**
 * Reads the OLD videos of a channel/group through a logged-in Telegram account (MTProto "userbot")
 * and hands them to the main bot the normal way: the account forwards them, oldest first, into its private
 * chat with the bot. The bot then stages/publishes them with the same code path as any owner upload, so
 * titles, course/subject/topic from captions, duplicate checks and auto publish all behave the same.
 *
 * Rules kept on purpose:
 *  - the account must be an OWNER account (its Telegram ID is in TELEGRAM_OWNER_ID) and a member of the chat;
 *  - chats with "restrict saving content" are skipped (Telegram refuses the forward; we never work around it);
 *  - nothing runs without TELEGRAM_API_ID, TELEGRAM_API_HASH and TELEGRAM_USERBOT_SESSION.
 * The session string is read from the environment only. It is never stored in the database or sent anywhere.
 */
import { effectiveMemBytes } from './ppspeed.js';

export interface UserbotDeps {
  db: any;
  env?: Record<string, string | undefined>;
  now?: () => number;
  /** @username of the main bot (without @) that receives the forwards. */
  botUsername: () => Promise<string>;
  notify?: (text: string) => Promise<any>;
  makeClient?: () => Promise<any>;
  batchSize?: number;       // messages forwarded per call (max 100 by Telegram)
  pageSize?: number;        // messages read per tick
  pauseMs?: number;         // wait between forward calls
  /** live watching: chats to list silently, and what to do with a video post (no Telegram message is ever sent) */
  watchChats?: () => string[];
  onPost?: (chat: string, msg: number, media: NonNullable<ReturnType<typeof mediaFromUserbotMessage>>, caption: string, hist?: boolean) => void;
  /** highest message id already known for a chat (queue/catalog); the catch-up scan reads only newer posts */
  lastKnown?: (chat: string) => number;
  /** how many posts wait in the ingest queue; the history import pauses while this is high (backpressure) */
  pendingQueue?: () => number;
  chatTitle?: (chat: string) => string;
  /** optional multi-session pool (see createUserbotPool). Reads spread across it; the watcher pins to its primary. Ignored when makeClient is set (tests). */
  pool?: UserbotPool;
}
const isVideoMsg = (m: any) => {
  if (!m || m.action) return false;
  const doc = m.video || m.document;
  if (!doc) return false;
  if (m.video) return true;
  const mime = String(doc.mimeType || doc.mime_type || '').toLowerCase();
  const attrs: any[] = doc.attributes || [];
  const name = String(attrs.find(a => a?.fileName)?.fileName || '');
  return mime.startsWith('video/') || /\.(mp4|mkv|ts|m2ts|m4v|webm|mov|avi|flv|3gp)$/i.test(name) ||
    attrs.some(a => a?.className === 'DocumentAttributeVideo' && !a.roundMessage);
};
export const userbotNeeds = (env: Record<string, string | undefined>) => [
  !env.TELEGRAM_API_ID && 'TELEGRAM_API_ID', !env.TELEGRAM_API_HASH && 'TELEGRAM_API_HASH', !env.TELEGRAM_USERBOT_SESSION && 'TELEGRAM_USERBOT_SESSION',
].filter(Boolean) as string[];
export const NEEDS_TEXT = 'Old video reading needs a Telegram login (userbot). Run "node scripts/userbot-login.mjs" once on a computer with the OWNER Telegram account (phone number, login code, 2-step password if any). Put the three values it prints in the server env: TELEGRAM_API_ID, TELEGRAM_API_HASH, TELEGRAM_USERBOT_SESSION. That account must be a member of the chat.';

// hub-v17: free front boxes (small cgroup limit) get gentle defaults so MTProto work never starves the HTTP server.
export function userbotWeakBox(env: Record<string, string | undefined> = process.env): boolean {
  if (env.PP_USERBOT_WEAK !== undefined) return env.PP_USERBOT_WEAK !== '0';
  try { return effectiveMemBytes() < 1536 * 1024 * 1024; } catch { return false; }
}
const withTimeout = <T>(p: Promise<T>, ms: number, what: string): Promise<T> => new Promise((ok, no) => {
  const t = setTimeout(() => no(new Error(what + '_timeout')), ms);
  p.then((v) => { clearTimeout(t); ok(v); }, (e) => { clearTimeout(t); no(e); });
});
export interface UserbotConnStatus { disabled: boolean; weak: boolean; warmingMs: number; fails: number; blockedForMs: number; deadReason: string }
const UB_DEAD = /AUTH_KEY_UNREGISTERED|AUTH_KEY_DUPLICATED|SESSION_REVOKED|USER_DEACTIVATED|PHONE_NUMBER_BANNED|session_not_logged_in/i;
/** hub-v17: ONE gate for every MTProto connect. Lazy start after boot (HTTP stabilizes first), exponential backoff
 *  between failed connects (a dead/flaky session must not burn 100% CPU in a reconnect storm), and a permanent stop
 *  on a dead session until the process restarts with a fresh one. Blocked attempts are instant throws, so the loops
 *  that call this every few seconds stay cheap. */
export function createConnectGuard(dp: { now?: () => number; env?: Record<string, string | undefined>; weak?: boolean } = {}) {
  const now = dp.now || Date.now;
  const env = dp.env || process.env;
  const weak = dp.weak ?? userbotWeakBox(env);
  const warmMs = Math.max(0, Number(env.PP_USERBOT_BOOT_DELAY_S ?? (weak ? 120 : 30)) * 1000);
  const t0 = now();
  let fails = 0, blockedUntil = 0, deadReason = '';
  return {
    check(): string { // '' = a connect attempt is allowed, else the block reason
      if (env.PP_USERBOT_DISABLE === '1') return 'disabled';
      if (deadReason) return deadReason;
      const t = now();
      if (t - t0 < warmMs) return 'warming';
      if (t < blockedUntil) return 'backoff';
      return '';
    },
    ok() { fails = 0; blockedUntil = 0; },
    fail(err: any) {
      const msg = String(err?.errorMessage || err?.message || err || 'unknown');
      if (UB_DEAD.test(msg)) { deadReason = 'dead_session: ' + msg.slice(0, 80); return; }
      fails++;
      const base = Math.min(900_000, 15_000 * 2 ** Math.min(6, fails - 1)); // 15s, 30s, 1m, 2m, 4m, 8m, then 15m cap
      blockedUntil = now() + base + Math.floor(Math.random() * base * 0.2);
    },
    status(): UserbotConnStatus { const t = now(); return { disabled: env.PP_USERBOT_DISABLE === '1', weak, warmingMs: Math.max(0, warmMs - (t - t0)), fails, blockedForMs: Math.max(0, blockedUntil - t), deadReason }; },
  };
}
export type ConnectGuard = ReturnType<typeof createConnectGuard>;
let connGuard: ConnectGuard = createConnectGuard();
export const userbotConnStatus = (): UserbotConnStatus => connGuard.status();

async function connectTelegram(env: Record<string, string | undefined>, session: string): Promise<any> {
  const blocked = connGuard.check(); // hub-v17: never even build a client while warming / backing off / dead
  if (blocked) throw new Error(blocked);
  const weak = userbotWeakBox(env);
  const mod: any = await import('telegram');
  const tg: any = mod.default || mod;
  const c = new tg.TelegramClient(new tg.sessions.StringSession(String(session)), Number(env.TELEGRAM_API_ID), String(env.TELEGRAM_API_HASH), {
    connectionRetries: Math.max(1, Number(env.PP_USERBOT_CONN_RETRIES ?? 3)),
    retryDelay: Math.max(500, Number(env.PP_USERBOT_RETRY_DELAY_MS ?? (weak ? 10_000 : 2000))),
    autoReconnect: env.PP_USERBOT_AUTORECONNECT ? env.PP_USERBOT_AUTORECONNECT !== '0' : !weak, // hub-v17: on a weak box a dropped client reconnects on demand (guarded), not in a 2 s background spin
  });
  try { c.setLogLevel('error'); } catch { /* older gramjs */ } // reconnect storms otherwise log every attempt into memory
  try {
    await withTimeout(c.connect(), Math.max(10_000, Number(env.PP_USERBOT_CONNECT_TIMEOUT_MS ?? (weak ? 45_000 : 60_000))), 'connect');
    if (!(await c.checkAuthorization())) { try { await c.disconnect(); } catch {} throw new Error('session_not_logged_in'); }
    const dialogs = env.PP_USERBOT_DIALOGS !== undefined ? Number(env.PP_USERBOT_DIALOGS) : (weak ? 0 : 300); // hub-v17: the entity-cache warm-up is RAM the weak front boxes do not have
    if (dialogs > 0 && env.PP_DOWNLOAD_NODE !== '1') try { await withTimeout(c.getDialogs({ limit: dialogs }), 30_000, 'dialogs'); } catch { /* entity cache warm-up is best effort */ } // lets id-only getMessages and live updates resolve chats
    connGuard.ok();
    return c;
  } catch (e) { connGuard.fail(e); try { await c.disconnect(); } catch {} throw e; }
}
/** One logged-in client per process. Telegram rejects the same session on two connections (AUTH_KEY_DUPLICATED),
 *  so backfill, the live watcher and big-video streaming all share this one. Returns null when not configured. */
let sharedP: Promise<any> | null = null;
let sharedGen = 0;
/** Drop the shared client (e.g. after a stream timeout); the next call reconnects. Watchers re-attach by themselves. */
export async function resetSharedUserbot(): Promise<void> {
  const p = sharedP; sharedP = null; sharedGen++;
  try { const c = await p; await c?.disconnect?.(); } catch { /* ignore */ }
}
export const isSharedUserbot = (c: any) => Boolean(c && c.__ssShared);
export async function sharedUserbotClient(env: Record<string, string | undefined> = process.env): Promise<any> {
  if (env.PP_USERBOT_DISABLE === '1') return null; // hub-v17: per-node kill switch (streaming falls back to the bot session)
  if (userbotNeeds(env).length) return null;
  if (!sharedP) {
    sharedP = (async () => {
      const c = await connectTelegram(env, String(env.TELEGRAM_USERBOT_SESSION));
      c.__ssShared = true;
      return c;
    })();
    sharedP.catch(() => { sharedP = null; }); // allow a retry later
  }
  return sharedP;
}

/** A small pool of userbot sessions: the server-env session plus extra sessions the owner added from the chat/admin
 *  (encrypted in ss_secrets). READS (backfill/catch-up/history import) spread across the pool, least-busy first,
 *  with FloodWait and error backoff per client. The live watcher and big-video STREAMING stay on the primary client
 *  (one Telegram session works on one connection; media access_hash is per session, so streams are not spread).
 *  Cap: PP_USERBOT_MAX (default 4). */
export interface PoolSession { id: string; label: string; hint: string; value: string }
export interface UserbotPoolDeps {
  env?: Record<string, string | undefined>;
  sessions?: () => PoolSession[]; // chat/admin-added sessions (values decrypted on demand)
  makeClient?: (session: string) => Promise<any>; // tests
  max?: number;
  now?: () => number;
}
/** A gramJS session is single-connection: the cluster snapshot replicates the session STORE to every node, so each
 *  node must connect only the sessions it owns. Pinned sessions (kv ub_node:<id>) connect only on their node;
 *  unpinned sessions connect only on the cluster leader. Without this filter every node connects the same session
 *  and Telegram kicks the other connections off (reconnect storm). */
export function filterSessionsForNode<T extends { id: string; value: string }>(sessions: T[], pinOf: (id: string) => string, nodeId: string, isLeader: boolean): T[] {
  return sessions.filter((s) => { const p = pinOf(s.id); return p ? p === nodeId : isLeader; });
}

/** Boot-time guard against duplicate session strings. Two rows (or a row plus the env session) holding the SAME
 *  string means two connectors for one single-connection session = a reconnect storm, possibly across nodes.
 *  Deterministic winner per string (lowest pin node id, tie -> lowest row id) so every node computes the same
 *  keeper; duplicates are logged so the owner can remove the extra row in Admin. */
export function dedupeSessionRows<T extends { id: string; value: string }>(rows: T[], pinOf: (id: string) => string, log: (...a: any[]) => void = () => {}): T[] {
  const byVal = new Map<string, T[]>();
  for (const r of rows) { const g = byVal.get(r.value); if (g) g.push(r); else byVal.set(r.value, [r]); }
  const out: T[] = [];
  for (const [v, g] of byVal) {
    const sorted = [...g].sort((a, b) => (pinOf(a.id) || '\uffff').localeCompare(pinOf(b.id) || '\uffff') || a.id.localeCompare(b.id));
    if (g.length > 1) log(`[userbot] duplicate session string in store (…${v.slice(-4)}): ids ${g.map((r) => r.id).join(', ')} pins [${g.map((r) => pinOf(r.id) || '-').join(', ')}] — every node uses ${sorted[0].id}; remove the duplicate row in Admin`);
    out.push(sorted[0]);
  }
  return out;
}

/** The env session conflicts when the same string sits in the store pinned to ANOTHER node (that node owns it), or
 *  unpinned (then only the leader may connect it). Returns the conflicting row, else null. */
export function envSessionBlocked<T extends { id: string; value: string }>(envVal: string, rows: T[], pinOf: (id: string) => string, nodeId: string, isLeader: boolean): { id: string; pin: string } | null {
  if (!envVal) return null;
  const dup = rows.find((r) => r.value === envVal);
  if (!dup) return null;
  const pin = pinOf(dup.id);
  if (pin) return pin === nodeId ? null : { id: dup.id, pin };
  return isLeader ? null : { id: dup.id, pin: '' };
}

export interface PoolEntryStatus { id: string; label: string; hint: string; source: 'env' | 'chat'; state: 'healthy' | 'busy' | 'floodwait' | 'offline' | 'idle'; busy: number; lastOk: number; lastErr: string; floodWaitS: number }
export function createUserbotPool(dp: UserbotPoolDeps = {}) {
  const env = dp.env || process.env;
  const now = dp.now || Date.now;
  const max = () => Math.max(1, Math.min(8, dp.max ?? Number(env.PP_USERBOT_MAX || 4)));
  type Entry = { id: string; label: string; hint: string; source: 'env' | 'chat'; value: string; clientP: Promise<any> | null; busy: number; lastOk: number; lastErr: string; floodUntil: number; deadUntil: number };
  let entries: Entry[] = [], gen = 0;
  function reload() {
    const seen = new Set<string>(); const want: { id: string; label: string; hint: string; source: 'env' | 'chat'; value: string }[] = [];
    if (!userbotNeeds(env).length) { const v = String(env.TELEGRAM_USERBOT_SESSION); want.push({ id: 'env', label: 'server env', hint: '…' + v.slice(-4), source: 'env', value: v }); seen.add(v); }
    for (const s of dp.sessions?.() || []) {
      if (want.length >= max()) break;
      if (!s?.value || seen.has(s.value)) continue; seen.add(s.value);
      want.push({ id: s.id, label: String(s.label || 'userbot').slice(0, 80), hint: String(s.hint || ''), source: 'chat', value: s.value });
    }
    const keep = new Map(entries.map((e) => [e.id, e]));
    entries = want.map((w) => {
      const e = keep.get(w.id);
      if (e && e.value === w.value) { e.label = w.label; e.hint = w.hint; return e; }
      if (e) void e.clientP?.then((c: any) => c?.disconnect?.()).catch(() => {});
      return { ...w, clientP: null, busy: 0, lastOk: 0, lastErr: '', floodUntil: 0, deadUntil: 0 };
    });
    for (const [, e] of keep) if (!entries.some((x) => x.id === e.id)) void e.clientP?.then((c: any) => c?.disconnect?.()).catch(() => {});
    gen++;
  }
  reload();
  const connectEntry = (e: Entry) => {
    if (!e.clientP) {
      e.clientP = (async () => {
        if (dp.makeClient) return dp.makeClient(e.value);
        if (e.source === 'env') return sharedUserbotClient(env);
        return connectTelegram(env, e.value);
      })();
      e.clientP.catch(() => { e.clientP = null; }); // allow a retry later
    }
    return e.clientP;
  };
  async function primary(): Promise<any> { return entries.length ? connectEntry(entries[0]) : null; }
  async function acquire(): Promise<{ client: any; release: (ok: boolean, floodS?: number) => void } | null> {
    const live = entries.filter((e) => now() >= e.floodUntil && now() >= e.deadUntil);
    if (!live.length) return null;
    const e = live.reduce((a, b) => (a.busy <= b.busy ? a : b));
    let client: any;
    try { client = await connectEntry(e); }
    catch (err: any) {
      const msg = String(err?.errorMessage || err?.message || err).slice(0, 120);
      e.lastErr = msg;
      // hub-v17: a guard block (warming/backoff/dead) is process-wide, not this session's fault — retry soon, it is cheap
      e.deadUntil = now() + (/^(warming|backoff|disabled)$/.test(msg) || msg.startsWith('dead_session') ? 5_000 : 60_000);
      return null;
    }
    if (!client) return null;
    e.busy++;
    let done = false;
    return { client, release: (ok, floodS = 0) => {
      if (done) return; done = true;
      e.busy = Math.max(0, e.busy - 1);
      if (floodS > 0) { e.floodUntil = now() + Math.min(3600, floodS) * 1000; e.lastErr = 'FloodWait ' + floodS + 's'; }
      else if (ok) { e.lastOk = now(); e.lastErr = ''; }
      else { e.deadUntil = now() + 30_000; }
    } };
  }
  const status = (): PoolEntryStatus[] => entries.map((e) => ({ id: e.id, label: e.label, hint: e.hint, source: e.source,
    state: now() < e.floodUntil ? 'floodwait' : now() < e.deadUntil ? 'offline' : e.busy > 0 ? 'busy' : e.lastOk ? 'healthy' : 'idle',
    busy: e.busy, lastOk: e.lastOk, lastErr: e.lastErr, floodWaitS: Math.max(0, Math.ceil((e.floodUntil - now()) / 1000)) }));
  return { reload, acquire, primary, status, count: () => entries.length, gen: () => gen, max };
}
export type UserbotPool = ReturnType<typeof createUserbotPool>;

/** A video/PDF post seen by the userbot, in the shape pp2's ingest queue expects. */
export function mediaFromUserbotMessage(m: any): { kind: 'v' | 'p'; fuid: string; fid: string; size: number; mime: string; dur: number; w: number; h: number; fname: string; thumb: null } | null {
  if (!m || m.action) return null;
  const doc = m.video || m.document || m.media?.document;
  if (!doc || doc.id == null) return null;
  const attrs: any[] = doc.attributes || [];
  const fname = String(attrs.find((a: any) => a?.fileName)?.fileName || '');
  const mime = String(doc.mimeType || doc.mime_type || '').toLowerCase();
  const va = attrs.find((a: any) => a?.className === 'DocumentAttributeVideo');
  const isVid = isVideoMsg({ ...m, video: m.video, document: doc });
  const isPdf = mime === 'application/pdf' || /\.pdf$/i.test(fname);
  if (!isVid && !isPdf) return null;
  if (m.noforwards || m.chat?.noforwards) return null; // protected content stays out, as on the bot path
  return { kind: isPdf && !isVid ? 'p' : 'v', fuid: 'd' + String(doc.id), fid: '', size: Number(String(doc.size ?? 0)) || 0,
    mime: isPdf && !isVid ? 'application/pdf' : mime.startsWith('video/') ? mime : 'video/mp4', dur: Math.round(Number(va?.duration || 0)) || 0,
    w: Number(va?.w || 0) || 0, h: Number(va?.h || 0) || 0, fname, thumb: null };
}
/** Telegram chat id in the Bot API form (-100... for channels/supergroups), or '' for private chats. */
export function botApiChatId(peer: any): string {
  if (!peer) return '';
  if (peer.channelId != null) return '-100' + String(peer.channelId);
  if (peer.chatId != null) return '-' + String(peer.chatId);
  return '';
}

export function createUserbot(d: UserbotDeps) {
  const db = d.db, env = d.env || process.env, now = d.now || Date.now;
  const batch = Math.min(100, d.batchSize ?? 20), page = Math.min(500, d.pageSize ?? 100), pause = d.pauseMs ?? 1500;
  db.exec(`CREATE TABLE IF NOT EXISTS ss_backfill (chat_id TEXT PRIMARY KEY, state TEXT NOT NULL, last_id INTEGER NOT NULL DEFAULT 0,
    scanned INTEGER NOT NULL DEFAULT 0, forwarded INTEGER NOT NULL DEFAULT 0, skipped INTEGER NOT NULL DEFAULT 0,
    next_at INTEGER NOT NULL DEFAULT 0, err TEXT, started_by INTEGER, updated_at INTEGER NOT NULL)`);
  db.prepare("UPDATE ss_backfill SET state='queued' WHERE state='running'").run();
  const row = (c: string) => db.prepare('SELECT * FROM ss_backfill WHERE chat_id=?').get(c);
  let client: any = null, running = false;
  const usePool = () => !d.makeClient && !!d.pool && d.pool.count() > 0;
  const configured = () => env.PP_USERBOT_DISABLE !== '1' && (userbotNeeds(env).length === 0 || !!d.makeClient || usePool()); // hub-v17: PP_USERBOT_DISABLE=1 = no userbot work on this node

  const getClient = async () => d.makeClient ? (client || (client = await d.makeClient())) : usePool() ? d.pool!.primary() : sharedUserbotClient(env);
  /** Read-side client: from the pool when one exists (least-busy, FloodWait/error backoff), else the single shared client. */
  async function withRead<T>(fn: (c: any, note: (floodS: number) => void) => Promise<T>): Promise<T> {
    if (!usePool()) return fn(await getClient(), () => {});
    const h = await d.pool!.acquire();
    if (!h) throw new Error('userbot_unavailable');
    let floodS = 0; const note = (s: number) => { if (s > floodS) floodS = s; };
    try { const v = await fn(h.client, note); h.release(floodS <= 0, floodS); return v; }
    catch (e: any) { h.release(false, Number(e?.seconds || floodS || 0)); throw e; }
  }
  function start(chatId: string, actor: number): string {
    if (!/^-?\d{5,16}$/.test(chatId)) return 'Chat id looks wrong.';
    const need = userbotNeeds(env);
    if (!d.makeClient && need.length) return `${NEEDS_TEXT}\nMissing now: ${need.join(', ')}.`;
    const r = row(chatId);
    if (r && r.state !== 'done' && r.state !== 'failed') return `Already reading this chat (${r.forwarded} videos sent so far).`;
    db.prepare(`INSERT INTO ss_backfill(chat_id,state,started_by,updated_at) VALUES(?,?,?,?)
      ON CONFLICT(chat_id) DO UPDATE SET state='queued',err=NULL,started_by=excluded.started_by,updated_at=excluded.updated_at,next_at=0`)
      .run(chatId, 'queued', actor, now());
    return 'Started. I read the chat from the oldest message, forward only videos to the bot, and message you when done.';
  }
  const sleep = (ms: number) => new Promise(r => setTimeout(r, ms));
  /** One unit of work. Safe to call often; one job at a time. */
  async function tick(): Promise<boolean> {
    if (running || !configured()) return false;
    const job = db.prepare("SELECT * FROM ss_backfill WHERE state='queued' AND next_at<=? ORDER BY updated_at LIMIT 1").get(now());
    if (!job) return false;
    running = true;
    const fail = (e: any, retryS = 0) => {
      if (retryS) db.prepare("UPDATE ss_backfill SET state='queued',next_at=?,updated_at=? WHERE chat_id=?").run(now() + retryS * 1000, now(), job.chat_id);
      else db.prepare("UPDATE ss_backfill SET state='failed',err=?,updated_at=? WHERE chat_id=?").run(String(e?.errorMessage || e?.message || e).slice(0, 200), now(), job.chat_id);
    };
    try {
      db.prepare("UPDATE ss_backfill SET state='running',updated_at=? WHERE chat_id=?").run(now(), job.chat_id);
      await withRead(async (c, note) => {
      if (!c) throw new Error('session_not_logged_in');
      const bot = await d.botUsername();
      const peer = /^-?\d+$/.test(job.chat_id) ? Number(job.chat_id) : job.chat_id;
      const ids: number[] = []; let scanned = 0, skipped = 0, lastSeen = job.last_id, count = 0;
      for await (const m of c.iterMessages(peer, { minId: job.last_id, reverse: true, limit: page })) {
        count++; scanned++; lastSeen = Math.max(lastSeen, Number(m.id));
        if (!isVideoMsg(m)) { skipped++; continue; }
        if (m.noforwards || m.chat?.noforwards) { skipped++; continue; }
        ids.push(Number(m.id));
      }
      let sent = 0;
      for (let i = 0; i < ids.length; i += batch) {
        const part = ids.slice(i, i + batch);
        try { await c.forwardMessages(bot, { messages: part, fromPeer: peer }); sent += part.length; }
        catch (e: any) {
          if (Number(e?.seconds) > 0) { // FloodWait: keep progress, try again later
            const done = i === 0 ? job.last_id : Math.max(job.last_id, part[0] - 1);
            db.prepare('UPDATE ss_backfill SET scanned=scanned+?,forwarded=forwarded+?,skipped=skipped+?,last_id=? WHERE chat_id=?').run(scanned, sent, skipped, done, job.chat_id);
            note(Math.min(3600, Number(e.seconds) + 5));
            fail(e, Math.min(3600, Number(e.seconds) + 5)); return;
          }
          throw e;
        }
        if (pause && i + batch < ids.length) await sleep(pause);
      }
      const finished = count < page;
      db.prepare(`UPDATE ss_backfill SET scanned=scanned+?,forwarded=forwarded+?,skipped=skipped+?,last_id=?,state=?,updated_at=? WHERE chat_id=?`)
        .run(scanned, sent, skipped, lastSeen, finished ? 'done' : 'queued', now(), job.chat_id);
      if (finished) {
        const r = row(job.chat_id);
        await d.notify?.(`Old videos of chat ${job.chat_id}: read ${r.scanned} messages, sent ${r.forwarded} videos to the bot (${r.skipped} were not videos or could not be forwarded). New videos still arrive live.`).catch?.(() => null);
      }
      });
    } catch (e: any) {
      fail(e);
      const forbidden = /FORWARDS_RESTRICTED|CHAT_ADMIN_REQUIRED|CHANNEL_PRIVATE|USER_NOT_PARTICIPANT|session_not_logged_in/.test(String(e?.errorMessage || e?.message));
      await d.notify?.(`Could not read old videos of chat ${job.chat_id}: ${forbidden ? String(e?.errorMessage || e?.message) : 'error, try again later'}.`)?.catch?.(() => null);
    } finally { running = false; }
    return true;
  }
  const status = (chatId: string) => row(chatId) || null;

  // ---- live watcher: new posts in watched chats go to the ingest queue. It only reads; it never sends anything. ----
  let watching: { c: any; fn: any; ev: any; gen: number } | null = null, watchBusy = false, watchFailAt = 0;
  const watched = () => new Set((d.watchChats?.() || []).map(String));
  /** exposed for tests: handle one incoming Telegram event */
  function handleEvent(ev: any): boolean {
    try {
      const m = ev?.message || ev;
      if (!m) return false; // hub-v15: the userbot's own posts count too (backup batches are reposted by this account); dedupe (chat+msg queue key, unique fuid) makes re-reading idempotent and the site never writes via the userbot, so there is no self-loop
      const chat = botApiChatId(m.peerId);
      if (!chat || !watched().has(chat)) return false;
      const media = mediaFromUserbotMessage(m);
      if (!media) return false;
      d.onPost?.(chat, Number(m.id), media, String(m.message || m.text || '').slice(0, 1200));
      return true;
    } catch { return false; }
  }
  const watchGen = () => usePool() ? d.pool!.gen() : sharedGen;
  async function ensureWatch(): Promise<boolean> {
    if (watching && watching.gen === watchGen()) return true;
    if (watching) watching = null; // client was replaced: attach to the new one
    if (watchBusy || !d.onPost || !configured() || now() - watchFailAt < 60_000) return false;
    watchBusy = true;
    try {
      const c = await getClient();
      if (!c) return false;
      const ev = d.makeClient ? null : new ((await import('telegram/events/index.js')) as any).NewMessage({});
      c.addEventHandler(handleEvent, ev);
      watching = { c, fn: handleEvent, ev, gen: watchGen() };
      return true;
    } catch (e: any) { watchFailAt = now(); console.error('[userbot] watch failed:', String(e?.errorMessage || e?.message || e).slice(0, 120)); return false; }
    finally { watchBusy = false; }
  }
  /** Gap closer for the live watcher and the bot's getUpdates: read-only look at the newest posts of every watched chat.
   *  Anything newer than lastKnown(chat) that is a video goes to the same ingest queue (duplicates are ignored there).
   *  Sends nothing. First look at a chat nobody has seen (lastKnown 0) takes only the newest 30 posts, marked as history. */
  let catchBusy = false;
  const catchStats = { runs: 0, found: 0, errors: 0, lastErr: '', lastAt: 0, lastChats: 0 };
  async function catchUp(): Promise<number> {
    if (catchBusy || !d.onPost || !configured()) return 0;
    catchBusy = true; let found = 0;
    try {
      const got = await withRead(async (c) => {
      if (!c) return 0;
      const chats = [...watched()].filter((x) => /^-?\d{5,16}$/.test(x));
      catchStats.lastChats = chats.length;
      for (const chat of chats) {
        try {
          const known = Number(d.lastKnown?.(chat) || 0);
          const peer = Number(chat);
          const take = (m: any, hist: boolean) => {
            if (!m) return; // hub-v15: the userbot's own posts count too (backup batches are reposted by this account); dedupe (chat+msg queue key, unique fuid) makes re-reading idempotent and the site never writes via the userbot, so there is no self-loop
            const media = mediaFromUserbotMessage(m);
            if (!media) return;
            d.onPost!(chat, Number(m.id), media, String(m.message || m.text || '').slice(0, 1200), hist);
            found++;
          };
          // 1) everything newer than what we know (a long outage is read page by page, oldest first)
          if (known > 0) for await (const m of c.iterMessages(peer, { minId: known, reverse: true, limit: 100 })) take(m, false);
          // 2) the newest 30 posts again: fills a hole below the newest known id; already-known ones are ignored by the queue
          for await (const m of c.iterMessages(peer, { limit: 30 })) take(m, known === 0 || Number(m.id) <= known);
        } catch (e: any) { catchStats.errors++; catchStats.lastErr = String(e?.errorMessage || e?.message || e).slice(0, 120); }
      }
      catchStats.runs++; catchStats.found += found; catchStats.lastAt = now();
      return found;
      });
      return got;
    } catch (e: any) { catchStats.errors++; catchStats.lastErr = String(e?.errorMessage || e?.message || e).slice(0, 120); }
    finally { catchBusy = false; }
    return found;
  }

  // ---- history import (master backup channel and any source): read the WHOLE history oldest first, list every video IN PLACE.
  // Nothing is forwarded or copied: each video keeps pointing at its own post, so 100000+ videos cost one read page each.
  // Resumable (last_id), idempotent (queue (chat,msg) + file id dedupe in the catalog), rate-limited, backpressured. Sends nothing.
  db.exec(`CREATE TABLE IF NOT EXISTS ss_import (chat_id TEXT PRIMARY KEY, state TEXT NOT NULL, title TEXT, last_id INTEGER NOT NULL DEFAULT 0,
    total INTEGER NOT NULL DEFAULT 0, scanned INTEGER NOT NULL DEFAULT 0, found INTEGER NOT NULL DEFAULT 0, next_at INTEGER NOT NULL DEFAULT 0,
    err TEXT, started_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, done_at INTEGER)`);
  db.prepare("UPDATE ss_import SET state='queued' WHERE state='running'").run();
  const impPage = Math.min(200, d.pageSize ?? 200), impMaxPending = Number(env.PP_IMPORT_MAX_PENDING || 2000);
  let impRunning = false;
  function startImport(chatId: string, title = ''): string {
    if (!/^-?\d{5,16}$/.test(chatId)) return 'Chat id looks wrong.';
    if (!configured()) return 'History import needs the Telegram userbot login (TELEGRAM_USERBOT_SESSION).';
    const r: any = db.prepare('SELECT * FROM ss_import WHERE chat_id=?').get(chatId);
    if (r && (r.state === 'queued' || r.state === 'running')) return 'Already importing this chat.';
    // a finished import is simply run again from the start: everything already listed is skipped by the dedupe
    db.prepare(`INSERT INTO ss_import(chat_id,state,title,started_at,updated_at) VALUES(?,?,?,?,?)
      ON CONFLICT(chat_id) DO UPDATE SET state='queued',err=NULL,last_id=0,scanned=0,found=0,done_at=NULL,next_at=0,updated_at=excluded.updated_at,started_at=excluded.started_at,title=excluded.title`)
      .run(chatId, 'queued', title || d.chatTitle?.(chatId) || '', now(), now());
    return 'Started';
  }
  const importStatus = (chatId?: string) => chatId ? (db.prepare('SELECT * FROM ss_import WHERE chat_id=?').get(chatId) || null) : db.prepare('SELECT * FROM ss_import ORDER BY started_at').all();
  async function importTick(): Promise<boolean> {
    if (impRunning || !configured()) return false;
    const job: any = db.prepare("SELECT * FROM ss_import WHERE state='queued' AND next_at<=? ORDER BY started_at LIMIT 1").get(now());
    if (!job) return false;
    if ((d.pendingQueue?.() ?? 0) > impMaxPending) return false; // let the catalog queue drain first
    impRunning = true;
    try {
      db.prepare("UPDATE ss_import SET state='running',updated_at=? WHERE chat_id=?").run(now(), job.chat_id);
      await withRead(async (c) => {
      if (!c) throw new Error('session_not_logged_in');
      const peer = Number(job.chat_id);
      if (!job.total) { try { const t: any = await c.getMessages(peer, { limit: 0 }); const n = Number(t?.total || 0); if (n) db.prepare('UPDATE ss_import SET total=? WHERE chat_id=?').run(n, job.chat_id); } catch {} }
      let count = 0, found = 0, lastSeen = job.last_id;
      const title = job.title || d.chatTitle?.(job.chat_id) || '';
      for await (const m of c.iterMessages(peer, { minId: job.last_id, reverse: true, limit: impPage })) {
        count++; lastSeen = Math.max(lastSeen, Number(m.id));
        if (!m) continue; // hub-v15: the userbot's own posts count too (backup batches are reposted by this account); dedupe (chat+msg queue key, unique fuid) makes re-reading idempotent and the site never writes via the userbot, so there is no self-loop
        const media: any = mediaFromUserbotMessage(m);
        if (!media) continue;
        media.inplace = 1; media.dt = Number(m.date || 0) || 0; media.ct = title;
        d.onPost?.(job.chat_id, Number(m.id), media, String(m.message || m.text || '').slice(0, 1200), true);
        found++;
      }
      const finished = count < impPage;
      db.prepare('UPDATE ss_import SET scanned=scanned+?,found=found+?,last_id=?,state=?,updated_at=?,done_at=?,next_at=? WHERE chat_id=?')
        .run(count, found, lastSeen, finished ? 'done' : 'queued', now(), finished ? now() : null, now() + Number(env.PP_IMPORT_PAUSE_MS ?? d.pauseMs ?? 1500), job.chat_id);
      if (finished) { const r: any = importStatus(job.chat_id); await d.notify?.(`Old videos import done for "${title || job.chat_id}": read ${r.scanned} messages, ${r.found} videos found and queued for the site (already listed ones are skipped).`)?.catch?.(() => null); }
      });
    } catch (e: any) {
      const secs = Number(e?.seconds || 0);
      if (secs > 0) db.prepare("UPDATE ss_import SET state='queued',next_at=?,err=?,updated_at=? WHERE chat_id=?").run(now() + Math.min(3600, secs + 5) * 1000, 'FloodWait ' + secs + 's', now(), job.chat_id);
      else {
        const msg = String(e?.errorMessage || e?.message || e).slice(0, 200);
        const retry = !/CHANNEL_PRIVATE|CHAT_ADMIN_REQUIRED|USER_NOT_PARTICIPANT|PEER_ID_INVALID|session_not_logged_in/.test(msg);
        db.prepare('UPDATE ss_import SET state=?,next_at=?,err=?,updated_at=? WHERE chat_id=?').run(retry ? 'queued' : 'failed', now() + 60_000, msg, now(), job.chat_id);
        if (!retry) await d.notify?.(`Could not import old videos of ${job.title || job.chat_id}: ${msg}. The Telegram login account (userbot) must be a member of that chat.`)?.catch?.(() => null);
      }
    } finally { impRunning = false; }
    return true;
  }
  function stopWatch() { if (!watching) return; try { watching.c.removeEventHandler(watching.fn, watching.ev); } catch {} watching = null; }
  return { start, tick, status, configured, needs: () => userbotNeeds(env), ensureWatch, stopWatch, handleEvent, catchUp, catchStats, startImport, importTick, importStatus, isWatching: () => !!watching, poolStatus: () => d.pool ? d.pool.status() : [], conn: (): UserbotConnStatus => ({ ...connGuard.status(), disabled: env.PP_USERBOT_DISABLE === '1' }) };
}
