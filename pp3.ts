import crypto from 'node:crypto';
import zlib from 'node:zlib';
import { telegramChatId, videoFromUpdate, type Video } from './video-ingest.js';
import { findGaps } from './detect.js';

const allowed = ['message', 'channel_post', 'edited_message', 'edited_channel_post', 'my_chat_member', 'callback_query'];
const ownImport = 'owner_import';
const BATCH_CAP = 40, MAX_READERS = 16;
const MAKE_ID = () => crypto.randomBytes(12).toString('base64url');
const ACTIVE = new Set(['member', 'administrator', 'creator']);
const delay = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));
class V3Error extends Error { constructor(message: string, public status = 400) { super(message); } }
class TelegramError extends Error {
  constructor(public code: number, public uncertain = false, public after = 0) { super(`telegram_${code || 'connection'}`); }
}
export async function readerTelegram(token: string, method: string, args: object) {
  // Use the official endpoint and don't print fetch errors (they may contain the request URL).
  if (!/^[1-9]\d{5,15}:[A-Za-z0-9_-]{25,80}$/.test(token)) throw new TelegramError(401);
  let res: Response;
  try {
    res = await fetch(`https://api.telegram.org/bot${token}/${method}`, { method: 'POST',
      redirect: 'error', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(args),
      signal: AbortSignal.timeout(method === 'getUpdates' ? 24_000 : 10_000) });
  } catch { throw new TelegramError(0, true); }
  let data: any;
  try { data = await res.json(); } catch { throw new TelegramError(res.status, true); }
  if (!data || !data.ok) throw new TelegramError(Number(data?.error_code || res.status), res.status >= 500,
    Math.min(3600, Math.max(0, Number(data?.parameters?.retry_after) || 0)));
  return data.result;
}
export interface V3Deps {
  db: any;
  secrets?: import('./secrets.js').SecretStore; // encrypted tokens added from the main bot chat (no env edit)
  touch: () => void;
  catalogAdd: (batch: any, media: Video, storage: string, msg: number) => string | null;
  catalogExists: (media: Video) => boolean;
  storage: () => string;
  owners: () => Set<number>;
  mainToken: () => string;
  app?: any;
  requireOwner?: (req: any, res: any) => boolean;
  cacheMetrics?: () => void;
  now?: () => number;
  env?: Record<string, string | undefined>;
  enabled?: boolean;
  telegram?: typeof readerTelegram;
  /** Document upload for the daily catalog backup (default: Bot API sendDocument). Returns the message id. */
  uploadDoc?: (token: string, chatId: string, name: string, data: Buffer, caption: string) => Promise<number>;
  copySpacingMs?: number;
  /** Team hooks (people.ts). Optional: without them only the owners are told and may act. */
  extraTargets?: (b: any, courses: string[]) => number[];
  canAct?: (user: number, b: any, courses: string[]) => boolean;
  onMainMessage?: (u: any) => Promise<boolean>;
  onJoin?: (chatId: string, title: string, type: string) => void;
  /** Env default for auto publish ("1" turns it on for every reader and owner import). */
  autoPublishDefault?: boolean;
}
export function createReaderSystem(d: V3Deps) {
  const db = d.db;
  const now = d.now || Date.now;
  const env = d.env || process.env;
  const telegram = d.telegram || readerTelegram;
  const uploadDoc = d.uploadDoc || (async (token: string, chatId: string, name: string, data: Buffer, caption: string) => {
    const fd = new FormData();
    fd.append('chat_id', chatId);
    fd.append('caption', caption);
    fd.append('disable_notification', 'true');
    fd.append('document', new Blob([new Uint8Array(data)]), name);
    const r: any = await (await fetch(`https://api.telegram.org/bot${token}/sendDocument`, { method: 'POST', body: fd, signal: AbortSignal.timeout(30_000) })).json();
    if (!r?.ok) throw new TelegramError(Number(r?.error_code || 0), true, Math.min(3600, Number(r?.parameters?.retry_after) || 0));
    return Number(r.result?.message_id || 0);
  });
  const st = new Map<string, any>();
  const q = (sql: string) => { if (!st.has(sql)) st.set(sql, db.prepare(sql)); return st.get(sql); };
  const tx = <T>(f: () => T): T => {
    db.exec('BEGIN IMMEDIATE');
    try { const v = f(); db.exec('COMMIT'); return v; }
    catch (e) { try { db.exec('ROLLBACK'); } catch {} throw e; }
  };
  db.exec(`
    CREATE TABLE IF NOT EXISTS source_chats (chat_id TEXT PRIMARY KEY, title TEXT NOT NULL DEFAULT '', chat_type TEXT NOT NULL,
      state TEXT NOT NULL DEFAULT 'pending', updated_at INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS reader_bots (id TEXT PRIMARY KEY, label TEXT NOT NULL, token_env TEXT NOT NULL UNIQUE,
      chat_ids TEXT NOT NULL, heartbeat_s INTEGER NOT NULL, stale_s INTEGER NOT NULL, enabled INTEGER NOT NULL DEFAULT 1,
      health TEXT NOT NULL DEFAULT 'pending', last_ok INTEGER, failed_at INTEGER, last_check INTEGER,
      reason TEXT, update_offset INTEGER NOT NULL DEFAULT 0, next_poll INTEGER NOT NULL DEFAULT 0);
    CREATE TABLE IF NOT EXISTS staged_batches (id TEXT PRIMARY KEY, reader_id TEXT NOT NULL, chat_id TEXT NOT NULL, chat_title TEXT NOT NULL,
      status TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, notified_at INTEGER,
      offline INTEGER NOT NULL DEFAULT 0, err TEXT, retry_at INTEGER NOT NULL DEFAULT 0);
    CREATE INDEX IF NOT EXISTS staged_batches_reader ON staged_batches(reader_id,status,chat_id,created_at);
    CREATE TABLE IF NOT EXISTS staged_items (id TEXT PRIMARY KEY, batch_id TEXT NOT NULL, reader_id TEXT NOT NULL, chat_id TEXT NOT NULL,
      message_id INTEGER NOT NULL, file_key TEXT NOT NULL, media TEXT NOT NULL, source_ts INTEGER NOT NULL DEFAULT 0,
      seen_at INTEGER NOT NULL, storage_chat TEXT, storage_msg INTEGER, copy_state TEXT NOT NULL DEFAULT 'queued', item_id TEXT,
      prev_hidden INTEGER, UNIQUE(reader_id,chat_id,message_id));
    CREATE INDEX IF NOT EXISTS staged_items_batch ON staged_items(batch_id,seen_at);
    CREATE INDEX IF NOT EXISTS staged_items_chat ON staged_items(chat_id,message_id);
    CREATE UNIQUE INDEX IF NOT EXISTS staged_items_public_item ON staged_items(item_id) WHERE item_id IS NOT NULL;
    CREATE TABLE IF NOT EXISTS reader_bot_events (id INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER NOT NULL,
      type TEXT NOT NULL, reader_id TEXT, batch_id TEXT, count INTEGER);
    CREATE TABLE IF NOT EXISTS reader_notice (id TEXT PRIMARY KEY, kind TEXT NOT NULL, batch_id TEXT NOT NULL, target INTEGER NOT NULL,
      due INTEGER NOT NULL, state TEXT NOT NULL DEFAULT 'pending');
  `);
  // A stale caller cannot make an unlive video visible via a legacy individual-video edit.
  db.exec(`CREATE TRIGGER IF NOT EXISTS items_stage_visibility BEFORE UPDATE OF hidden ON items
    WHEN NEW.hidden=0 AND EXISTS(SELECT 1 FROM staged_items i JOIN staged_batches b ON b.id=i.batch_id
      WHERE i.item_id=NEW.id AND b.status<>'live')
    BEGIN SELECT RAISE(ABORT, 'Relive this batch first'); END;`);
  const readerColumns = new Set(q('PRAGMA table_info(reader_bots)').all().map((x:any)=>x.name));
  if (!readerColumns.has('mode')) db.exec("ALTER TABLE reader_bots ADD COLUMN mode TEXT NOT NULL DEFAULT 'polling'");
  if (!readerColumns.has('relay_seen')) db.exec('ALTER TABLE reader_bots ADD COLUMN relay_seen INTEGER');
  if (!readerColumns.has('role')) db.exec("ALTER TABLE reader_bots ADD COLUMN role TEXT NOT NULL DEFAULT 'reader'");
  if (!readerColumns.has('auto_publish')) db.exec('ALTER TABLE reader_bots ADD COLUMN auto_publish INTEGER');
  if (!readerColumns.has('team_user_id')) db.exec('ALTER TABLE reader_bots ADD COLUMN team_user_id INTEGER');
  const cols=(table:string)=>new Set(q(`PRAGMA table_info(${table})`).all().map((x:any)=>x.name));
  if (!cols('reader_bots').has('secret_id')) db.exec('ALTER TABLE reader_bots ADD COLUMN secret_id TEXT');
  if (!cols('staged_batches').has('requested_by')) db.exec('ALTER TABLE staged_batches ADD COLUMN requested_by TEXT');
  if (!cols('reader_bot_events').has('actor')) db.exec('ALTER TABLE reader_bot_events ADD COLUMN actor TEXT');
  db.exec(`CREATE TABLE IF NOT EXISTS reader_replay (reader_id TEXT NOT NULL, digest TEXT NOT NULL, at INTEGER NOT NULL, PRIMARY KEY(reader_id,digest));
    CREATE INDEX IF NOT EXISTS reader_replay_at ON reader_replay(at);`);
  q("UPDATE staged_batches SET status='staged', err='interrupted_review' WHERE status='publishing'").run();
  q("UPDATE reader_notice SET state='unknown' WHERE state='sending'").run();
  const events = (type: string, reader: string | null = null, batch: string | null = null, count: number | null = null, actor: string | null = null) => {
    q('INSERT INTO reader_bot_events(at,type,reader_id,batch_id,count,actor) VALUES(?,?,?,?,?,?)').run(now(),type,reader,batch,count,actor);
  };
  const reader = (id: string) => q('SELECT * FROM reader_bots WHERE id=?').get(id);
  const batch = (id: string) => q('SELECT * FROM staged_batches WHERE id=?').get(id);
  const items = (id: string) => q('SELECT * FROM staged_items WHERE batch_id=? ORDER BY seen_at,id').all(id);
  const chats = (r: any): string[] => JSON.parse(r.chat_ids);
  const batchCourses = (b: any): string[] => {
    const out = new Set<string>();
    for (const it of items(b.id)) { try { const c = String(JSON.parse(it.media).course || '').trim(); if (c) out.add(c); } catch {} }
    return [...out];
  };
  q("CREATE TABLE IF NOT EXISTS ss_settings (k TEXT PRIMARY KEY, v TEXT NOT NULL)").run();
  const setting = (k: string) => q('SELECT v FROM ss_settings WHERE k=?').get(k)?.v as string | undefined;
  const setSetting = (k: string, v: string) => { q('INSERT INTO ss_settings(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v').run(k,v); };
  const autoPublishOn = (r: any) => r?.id === ownImport ? process.env.PP_OWNER_IMPORT_REVIEW !== '1' : (r?.auto_publish ?? null) !== null ? !!r.auto_publish : (setting('auto_publish') ?? (d.autoPublishDefault ? '1' : '0')) === '1';
  const secret = (r: any) => r.id === ownImport ? d.mainToken() : r.secret_id ? String(d.secrets?.get(r.secret_id) || '') : String(env[r.token_env] || '');
  const relaySecret = (r: any) => String(env[r.token_env.replace(/_TOKEN$/, '_RELAY_SECRET')] || '');
  const lookupReader = (id: string) => { const r = reader(id); if (!r) throw new V3Error('Reader not found',404); return r; };
  const lookupBatch = (id: string) => { const b = batch(id); if (!b) throw new V3Error('Batch not found',404); return b; };
  const ownerView = (r: any) => ({ id: r.id,label: r.label, tokenEnv:r.token_env || null, chatIds:chats(r),
    role:r.id===ownImport?'owner_import':r.role,teamUserId:r.team_user_id || null,mode:r.id===ownImport?'manual':r.mode,heartbeatSeconds:r.heartbeat_s,staleSeconds:r.stale_s,enabled:!!r.enabled,health:r.health,status:r.enabled?r.health:'paused',
    lastOkAt:r.last_ok,lastCheckAt:r.last_check, reason:r.reason, configured:r.id === ownImport || !!secret(r), managed:r.id!==ownImport });
  const batchView = (b: any, n?: number) => ({ id:b.id, readerId:b.reader_id,chatId:b.chat_id,chatTitle:b.chat_title,
    status:b.status,createdAt:b.created_at,updatedAt:b.updated_at,itemCount:n ?? (q('SELECT count(*) AS c FROM staged_items WHERE batch_id=?').get(b.id).c),
    reason:b.err, requestedBy:b.requested_by, offline:!!b.offline });
  const itemView = (r: any) => { const m = JSON.parse(r.media); return { id:r.id, title:m.title, caption:m.caption, duration:m.duration,
    size:m.size,mime:m.mime,course:m.course,groupId:m.groupId, messageId:r.message_id,broken:m.broken,forwarded:m.forwarded,flags:m.flags||[],
    status:r.copy_state, videoId:r.item_id }; };
  const enqueue = (kind: string, b: any, later = 0) => {
    const r = reader(b.reader_id);
    const targets = new Set([...d.owners(),...(r?.role==='team_admin' && kind==='staged' && r.team_user_id ? [r.team_user_id] : []),
      ...(kind==='staged' ? (d.extraTargets?.(b,batchCourses(b)) || []) : [])]);
    for (const owner of targets) {
      if (!Number.isSafeInteger(owner) || owner <= 0) continue;
      const id = `${kind}:${b.id}:${b.updated_at}:${owner}`;
      q('INSERT OR IGNORE INTO reader_notice(id,kind,batch_id,target,due) VALUES(?,?,?,?,?)').run(id,kind,b.id,owner,now()+later);
    }
  };
  const EPOCH_NOTICE = 5_000;
  function noteJoin(update: any) {
    const ev = update?.my_chat_member; const cid = telegramChatId(ev?.chat?.id);
    if (!cid || !['group','supergroup','channel'].includes(ev.chat.type)) return;
    const s = ACTIVE.has(ev.new_chat_member?.status) ? 'pending' : 'left';
    q(`INSERT INTO source_chats(chat_id,title,chat_type,state,updated_at) VALUES(?,?,?,?,?) ON CONFLICT(chat_id) DO UPDATE SET
      title=excluded.title,chat_type=excluded.chat_type,state=excluded.state,updated_at=excluded.updated_at`)
      .run(cid,String(ev.chat.title || '').slice(0,100),ev.chat.type,s,now());
    if (s==='pending') { try { d.onJoin?.(cid,String(ev.chat.title || '').slice(0,100),ev.chat.type); } catch {} }
  }
  /** Helper bot whose token was sent in the owner's chat: stored encrypted, registered and checked right away. The token is never returned. */
  function addDynamicReader(body: { label: string; chatIds: string[]; token: string; by: number; anon?: boolean }) {
    if (!d.secrets?.available()) throw new V3Error('Server has no encryption key (SECRETS_KEY).', 409);
    const token = String(body.token || '').trim();
    if (!/^[1-9]\d{5,15}:[A-Za-z0-9_-]{25,80}$/.test(token)) throw new V3Error('That is not a Telegram bot token.');
    if (token === d.mainToken()) throw new V3Error('That is the main bot token. Use a separate helper bot.', 409);
    for (const r of q('SELECT * FROM reader_bots WHERE secret_id IS NOT NULL').all()) if (d.secrets.get(r.secret_id) === token) throw new V3Error('This helper bot is already added.', 409);
    for (const r of q("SELECT token_env FROM reader_bots WHERE secret_id IS NULL AND id<>'owner_import'").all()) if (env[r.token_env] === token) throw new V3Error('This helper bot is already added (server env).', 409);
    const tag = MAKE_ID().replace(/[^A-Za-z0-9]/g, '').slice(0, 12).toUpperCase();
    const view = addReader({ label: body.label, tokenEnv: `TELEGRAM_READER_DYN_${tag}_TOKEN`, chatIds: body.chatIds, role: 'reader', mode: 'polling' });
    const sid = d.secrets.put('bot_token', body.label, token, body.by);
    q('UPDATE reader_bots SET secret_id=? WHERE id=?').run(sid, view.id);
    events('reader_added_chat', view.id, null, null, String(body.by));
    return ownerView(reader(view.id));
  }
  /** Remove = stop it, delete its stored token, keep its rows (batches already published stay owned and visible). */
  function removeReader(id: string) {
    const r = lookupReader(id);
    if (r.id === ownImport) throw new V3Error('Owner import cannot be removed.');
    if (r.secret_id) d.secrets?.remove(r.secret_id);
    q("UPDATE reader_bots SET enabled=0,secret_id=NULL,health='offline',reason='removed_by_owner' WHERE id=?").run(id);
    events('reader_removed',id);
    return true;
  }
  function addReader(body: any) {
    const label = typeof body?.label === 'string' ? body.label.trim().slice(0,80) : '';
    const tokenEnv = typeof body?.tokenEnv === 'string' ? body.tokenEnv.trim() : '';
    const role = body?.role || 'reader';
    if (!['reader','team_admin'].includes(role)) throw new V3Error('Role must be reader or team_admin');
    const teamUser = role==='team_admin' ? telegramChatId(body?.teamUserId) : '';
    if (role==='team_admin' && (!teamUser || teamUser.startsWith('-') || d.owners().has(Number(teamUser)))) throw new V3Error('Choose the assigned non-owner Telegram user ID');
    const cs: string[] = Array.isArray(body?.chatIds) ? body.chatIds.map(telegramChatId) : [];
    const chatIds: string[] = [...new Set([...cs,...(teamUser?[teamUser]:[])])];
    const mode = body?.mode || 'polling';
    if (!['polling','relay'].includes(mode) || (role==='team_admin' && mode!=='polling')) throw new V3Error('Team admin bots use a dedicated poller');
    const hb = Number(body?.heartbeatSeconds ?? 45), stale = Number(body?.staleSeconds ?? 180);
    if (!label || !/^TELEGRAM_READER_[A-Z0-9_]{1,40}_TOKEN$/.test(tokenEnv)) throw new V3Error('Label and TELEGRAM_READER_*_TOKEN env name required');
    if (!chatIds.length || chatIds.length > 20 || chatIds.some(x => !x || (!x.startsWith('-') && x!==teamUser && !d.owners().has(Number(x))))) throw new V3Error('Add 1–20 approved group/channel IDs or owner DM IDs');
    if (!Number.isInteger(hb) || hb < 15 || hb > 300 || !Number.isInteger(stale) || stale < hb*2 || stale > 86_400) throw new V3Error('Health interval 15–300s; threshold at least twice the interval');
    if (q('SELECT count(*) c FROM reader_bots').get().c >= MAX_READERS) throw new V3Error('Reader limit reached',409);
    const v = env[tokenEnv];
    if (v && (v === d.mainToken() || q('SELECT token_env FROM reader_bots').all().some((r:any) => env[r.token_env] === v))) throw new V3Error('Use a separate reader token or its existing registration',409);
    if (q('SELECT id FROM reader_bots WHERE token_env=?').get(tokenEnv)) throw new V3Error('Reader already registered',409);
    const id = MAKE_ID();
    q('INSERT INTO reader_bots(id,label,token_env,chat_ids,heartbeat_s,stale_s,mode,role,team_user_id,auto_publish) VALUES(?,?,?,?,?,?,?,?,?,?)').run(id,label,tokenEnv,JSON.stringify(chatIds),hb,stale,mode,role,teamUser?Number(teamUser):null,typeof body?.autoPublish==='boolean'?(body.autoPublish?1:0):null);
    events('reader_registered',id);
    return ownerView(reader(id));
  }
  function ingest(id: string, update: any, explicit = false) {
    const r = reader(id);
    if (!r || !r.enabled || (id === ownImport && !explicit)) return false;
    const raw = update?.message || update?.channel_post || update?.edited_message || update?.edited_channel_post;
    const m = videoFromUpdate(update);
    if (!m || !chats(r).includes(m.chatId)) return false;
    if (raw?.chat?.type==='private') {
      const sender = Number(raw.from?.id);
      if (sender!==Number(m.chatId) || (!d.owners().has(sender) && !(r.role==='team_admin' && r.team_user_id===sender))) return false;
    }
    return tx(() => {
      const prev = q('SELECT * FROM staged_items WHERE reader_id=? AND chat_id=? AND message_id=?').get(id,m.chatId,m.messageId);
      if (prev) {
        const b = batch(prev.batch_id);
        // Never change already-reviewed material out from under an operator or edit the catalog automatically.
        if (m.edited && b?.status === 'staged' && !prev.storage_msg && prev.copy_state === 'queued' && prev.file_key === m.fileUniqueId && m.sourceTs >= prev.source_ts) {
          q('UPDATE staged_items SET media=?,source_ts=? WHERE id=?').run(JSON.stringify(m),m.sourceTs,prev.id);
          q('UPDATE staged_batches SET updated_at=? WHERE id=?').run(now(),b.id);
        }
        return false;
      }
      if (q(`SELECT i.id FROM staged_items i JOIN staged_batches b ON b.id=i.batch_id
          WHERE i.reader_id=? AND i.chat_id=? AND i.file_key=? AND b.status<>'discarded'`).get(id,m.chatId,m.fileUniqueId)) return false;
      const old = q(`SELECT b.* FROM staged_batches b WHERE b.reader_id=? AND b.chat_id=? AND b.status='staged'
        AND b.err IS NULL AND b.updated_at>? AND (SELECT count(*) FROM staged_items WHERE batch_id=b.id)<?
        ORDER BY b.updated_at DESC LIMIT 1`).get(id,m.chatId,now()-6*60*60*1000,BATCH_CAP);
      const bid = old?.id || MAKE_ID(), t = now();
      if (!old) q(`INSERT INTO staged_batches(id,reader_id,chat_id,chat_title,status,created_at,updated_at)
          VALUES(?,?,?,?,'staged',?,?)`).run(bid,id,m.chatId,m.chatTitle || (id===ownImport?'Owner import':r.label),t,t);
      q('INSERT INTO staged_items(id,batch_id,reader_id,chat_id,message_id,file_key,media,source_ts,seen_at) VALUES(?,?,?,?,?,?,?,?,?)')
        .run(MAKE_ID(),bid,id,m.chatId,m.messageId,m.fileUniqueId,JSON.stringify(m),m.sourceTs,t);
      q('UPDATE staged_batches SET updated_at=? WHERE id=?').run(t,bid);
      return true;
    });
  }
  function hideBatch(b: any, offline: boolean, actor: string | null = null) {
    const t = now();
    q('UPDATE staged_items SET prev_hidden=(SELECT hidden FROM items WHERE id=staged_items.item_id) WHERE batch_id=? AND item_id IS NOT NULL').run(b.id);
    q('UPDATE items SET hidden=1 WHERE id IN (SELECT item_id FROM staged_items WHERE batch_id=? AND item_id IS NOT NULL)').run(b.id);
    q("UPDATE staged_batches SET status='unlive',offline=?,updated_at=? WHERE id=?").run(offline?1:0,t,b.id);
    events(offline?'auto_unlive':'unlive',b.reader_id,b.id,null,actor);
    if (offline) enqueue('unlive',batch(b.id));
  }
  function flagDown(id: string, reason: string, instant = false) {
    let changed = false;
    tx(() => {
      const r = lookupReader(id), t = now(), since = r.failed_at ?? t;
      const sinceRelay = reason==='relay_heartbeat_missing' && r.relay_seen != null && t-r.relay_seen >= r.stale_s*1000;
      const health = !r.enabled ? 'paused' : instant || sinceRelay || t-since >= r.stale_s*1000 ? 'offline' : 'degraded';
      q('UPDATE reader_bots SET health=?,reason=?,failed_at=?,last_check=? WHERE id=?').run(health,reason,since,t,id);
      if (health !== r.health) events(health,id);
      if (r.role==='reader' && (health === 'offline' || health === 'paused')) {
        for (const b of q("SELECT * FROM staged_batches WHERE reader_id=? AND status='live'").all(id)) { hideBatch(b,true); changed = true; }
      }
    });
    if (changed) d.touch();
  }
  function flagHealthy(id: string) {
    tx(() => {
      const r = lookupReader(id);
      if (!r.enabled) return;
      q("UPDATE reader_bots SET health='healthy',reason=NULL,failed_at=NULL,last_ok=?,last_check=? WHERE id=?").run(now(),now(),id);
      if (r.health !== 'healthy') events('healthy',id);
      if (r.health !== 'healthy') for (const b of q("SELECT * FROM staged_batches WHERE reader_id=? AND status='unlive' AND offline=1").all(id)) {
        q('UPDATE staged_batches SET updated_at=? WHERE id=?').run(now(),b.id); enqueue('recovery',batch(b.id));
      }
    });
  }
  const busy = new Set<string>();
  async function checkAndPoll(id: string) {
    if (!d.enabled) return;
    const r = lookupReader(id);
    if (!r.enabled || id===ownImport || busy.has(id)) return;
    busy.add(id);
    try {
      const token = secret(r);
      if (!token || token===d.mainToken()) throw new TelegramError(401);
      const me = await telegram(token,'getMe',{});
      if (!me?.id || !me.is_bot) throw new TelegramError(401);
      for (const cid of chats(r)) {
        // Telegram cannot answer getChatMember for the bot-owner DM; the private allowlist is already owner-only.
        if (!cid.startsWith('-')) continue;
        const check = await telegram(token,'getChatMember',{chat_id:cid,user_id:me.id});
        if (!ACTIVE.has(check?.status) && !(check?.status==='restricted' && check?.is_member)) throw new TelegramError(403);
      }
      if (r.mode==='relay') {
        const newest = lookupReader(id);
        if (!newest.enabled) return;
        if (!newest.relay_seen || now()-newest.relay_seen >= newest.stale_s*1000 || relaySecret(newest).length<32) flagDown(id,'relay_heartbeat_missing');
        else flagHealthy(id);
        return;
      }
      const upd = await telegram(token,'getUpdates',{offset:r.update_offset,timeout:8,limit:100,allowed_updates:allowed});
      if (!Array.isArray(upd)) throw new TelegramError(502);
      if (!lookupReader(id).enabled) return;
      let offset = r.update_offset;
      for (const u of upd) {
        if (!Number.isSafeInteger(u?.update_id) || u.update_id < offset) continue;
        const cm = u.my_chat_member;
        if (cm && chats(r).includes(telegramChatId(cm.chat?.id))) noteJoin(u);
        else if (u.callback_query && r.role==='team_admin') await teamUpdate(r,u.callback_query);
        else ingest(id,u);
        offset = u.update_id + 1;
        // Advance only after staging the authorized event. A crash replays idempotently.
        q('UPDATE reader_bots SET update_offset=? WHERE id=?').run(offset,id);
      }
      flagHealthy(id); // a successful empty poll is healthy
    } catch (e) {
      const te = e instanceof TelegramError ? e : new TelegramError(0);
      if (te.after) q('UPDATE reader_bots SET next_poll=? WHERE id=?').run(now()+te.after*1000,id);
      if (lookupReader(id).enabled) flagDown(id,te.code===409?'polling_conflict':te.code===401?'credential_unavailable':te.code===403?'source_access_lost':te.code===429?'telegram_rate_limited':'reader_connection');
    } finally { busy.delete(id); }
  }
  /** An approved bot can keep its current receiver and explicitly push signed events it already received. */
  function receiveRelay(id: string, receivedAt: any, signature: any, raw: any, body: any) {
    if (!d.enabled || !Buffer.isBuffer(raw) || raw.length > 100_000 || !/^[A-Za-z0-9_-]{16}$/.test(id)) throw new V3Error('Not found',404);
    const r = reader(id), t=now();
    if (!r || !r.enabled || r.mode!=='relay') throw new V3Error('Not found',404);
    const key=relaySecret(r);
    const time=String(receivedAt||''), sig=String(signature||'');
    if (key.length<32 || !/^\d{1,16}$/.test(time) || Math.abs(t-Number(time))>300_000 || !/^[a-f0-9]{64}$/.test(sig)) throw new V3Error('Unauthorized',401);
    const want=crypto.createHmac('sha256',key).update(`${id}.${time}.`).update(raw).digest();
    if (!crypto.timingSafeEqual(want,Buffer.from(sig,'hex'))) throw new V3Error('Unauthorized',401);
    const u=body?.update;
    if (body?.heartbeat!==true && (!u || !Number.isSafeInteger(u.update_id))) throw new V3Error('Expected a heartbeat or a delivered Telegram update');
    const dig=body?.heartbeat===true?sig:crypto.createHash('sha256').update('update:'+String(u.update_id)).digest('hex');
    q('DELETE FROM reader_replay WHERE at<?').run(t-2*86400_000);
    // A replay never refreshes a lease. A crash before recording the digest safely replays media dedupe.
    if (q('SELECT digest FROM reader_replay WHERE reader_id=? AND digest=?').get(id,dig)) return {accepted:false,duplicate:true};
    let accepted=false;
    if (u && body?.heartbeat!==true) {
      const cm=u.my_chat_member;
      if (cm && chats(r).includes(telegramChatId(cm.chat?.id))) noteJoin(u);
      else accepted=ingest(id,u);
    }
    q('INSERT INTO reader_replay(reader_id,digest,at) VALUES(?,?,?)').run(id,dig,t);
    q('UPDATE reader_bots SET relay_seen=? WHERE id=?').run(t,id);
    return {accepted,duplicate:false};
  }
  function configureReader(id: string, action: string) {
    const r = lookupReader(id);
    if (r.id === ownImport) throw new V3Error('Owner import is not a polling bot');
    if (action === 'pause') {
      q('UPDATE reader_bots SET enabled=0 WHERE id=?').run(id);
      flagDown(id,'manually_paused',true);
    } else if (action === 'resume') {
      q("UPDATE reader_bots SET enabled=1,health='pending',last_check=NULL,failed_at=NULL,next_poll=0,reason=NULL,relay_seen=NULL WHERE id=?").run(id);
    } else if (action !== 'check') throw new V3Error('Unknown reader action');
    return ownerView(reader(id));
  }
  function action(id: string, op: string, actor = 'owner') {
    let changed = false;
    const out = tx(() => {
      const b = lookupBatch(id); const r = lookupReader(b.reader_id); const t = now();
      if (op === 'publish' && ['publishing','live'].includes(b.status)) return batchView(b);
      if (op === 'publish' && b.status === 'staged') {
        if (!d.enabled) throw new V3Error('Telegram writes are disabled on this preview',409);
        if (r.id!==ownImport && (!r.enabled || r.health!=='healthy')) throw new V3Error('Reader is not healthy',409);
        if (!telegramChatId(d.storage()) || !secret(r)) throw new V3Error('Approved media storage and reader credentials are required',409);
        if (items(id).some((x:any)=>x.copy_state==='attempting')) throw new V3Error('A media copy has an unconfirmed outcome; keep staged and review storage',409);
        q("UPDATE staged_batches SET status='publishing',err=NULL,retry_at=0,updated_at=?,requested_by=? WHERE id=?").run(t,actor,id); events('publish_queued',r.id,id,null,actor);
      } else if (op === 'unlive' && b.status === 'live') {
        hideBatch(b,false,actor); changed = true;
      } else if (op === 'relive' && b.status === 'unlive') {
        if (r.id!==ownImport && (!r.enabled || r.health!=='healthy')) throw new V3Error('Reader is not healthy yet',409);
        q("UPDATE staged_batches SET status='live',offline=0,updated_at=?,err=NULL WHERE id=?").run(t,id);
        q(`UPDATE items SET hidden=(SELECT coalesce(i.prev_hidden,0) FROM staged_items i WHERE i.item_id=items.id)
            WHERE id IN (SELECT item_id FROM staged_items WHERE batch_id=? AND item_id IS NOT NULL)`).run(id);
        events('relive',r.id,id,null,actor); changed = true;
      } else if (op === 'discard' && ['staged','unlive'].includes(b.status)) {
        q("UPDATE staged_batches SET status='discarded',updated_at=? WHERE id=?").run(t,id); events('discard',r.id,id,null,actor);
      } else throw new V3Error('Action not available for this batch state',409);
      return batchView(batch(id));
    });
    if (changed) d.touch();
    return out;
  }

  async function publishQueued(id: string) {
    const k = 'publish:'+id;
    if (!d.enabled || busy.has(k)) return;
    let b = lookupBatch(id);
    if (b.status !== 'publishing' || b.retry_at > now()) return;
    busy.add(k);
    try {
      const r = lookupReader(b.reader_id);
      const storage = telegramChatId(d.storage()), token = secret(r);
      if (!storage || !token || (r.id!==ownImport && (!r.enabled || r.health!=='healthy'))) throw new V3Error('reader_not_ready');
      for (const it of items(id)) {
        const latest = lookupReader(r.id);
        if (latest.id!==ownImport && (!latest.enabled || latest.health!=='healthy')) throw new V3Error('reader_not_ready');
        const m: Video = JSON.parse(it.media);
        if (d.catalogExists(m)) { q("UPDATE staged_items SET copy_state='duplicate' WHERE id=?").run(it.id); continue; }
        if (it.storage_msg) {
          if (String(it.storage_chat)!==storage) throw new V3Error('storage_changed_requires_review');
          continue;
        }
        if (it.copy_state==='attempting') throw new V3Error('copy_outcome_unknown');
        q("UPDATE staged_items SET copy_state='attempting' WHERE id=?").run(it.id);
        try {
          // Re-use the exact file_id from an authorized delivered update, not a guessed message ID.
          // Telegram file IDs are scoped to the reader, so that reader must be allowed to post in storage.
          const result = await telegram(token,m.document?'sendDocument':'sendVideo',{
            chat_id:storage,[m.document?'document':'video']:m.fileId,disable_notification:true,
          });
          if (!Number.isSafeInteger(result?.message_id) || result.message_id <= 0) throw new TelegramError(0,true);
          q("UPDATE staged_items SET storage_chat=?,storage_msg=?,copy_state='stored' WHERE id=?").run(storage,result.message_id,it.id);
          const spacing = d.copySpacingMs ?? 1100;
          if (spacing > 0) await delay(spacing);
        } catch (err) {
          const e = err instanceof TelegramError ? err : new TelegramError(0,true);
          if (!e.uncertain) q("UPDATE staged_items SET copy_state='queued' WHERE id=?").run(it.id);
          if (e.code===429 && e.after) {
            q('UPDATE staged_batches SET retry_at=?,err=? WHERE id=?').run(now()+e.after*1000,'telegram_rate_limited',id); return;
          }
          throw new V3Error(e.uncertain?'copy_outcome_unknown':'storage_copy_failed');
        }
      }
      // Commit visibility of the entire batch in one synchronous transaction.
      const count = tx(() => {
        b = lookupBatch(id);
        const last = lookupReader(b.reader_id);
        if (last.id!==ownImport && (!last.enabled || last.health!=='healthy')) throw new V3Error('reader_not_ready');
        let n = 0;
        for (const it of items(id)) {
          if (!it.storage_msg || it.copy_state==='duplicate') continue;
          const item = d.catalogAdd(b,JSON.parse(it.media),storage,it.storage_msg);
          if (item) { q("UPDATE staged_items SET item_id=?,copy_state='live' WHERE id=?").run(item,it.id); n++; }
          else q("UPDATE staged_items SET copy_state='duplicate' WHERE id=?").run(it.id);
        }
        q('UPDATE staged_batches SET status=?,updated_at=?,retry_at=0,err=? WHERE id=?').run(n?'live':'discarded',now(),n?null:'all_duplicates',id);
        events(n?'published':'duplicates_only',b.reader_id,id,n,b.requested_by);
        return n;
      });
      if (count) d.touch();
    } catch (e) {
      const reason = e instanceof V3Error ? e.message : 'catalog_publish_failed';
      q("UPDATE staged_batches SET status='staged',err=?,updated_at=? WHERE id=? AND status='publishing'").run(reason,now(),id);
      events(reason,b.reader_id,id);
    } finally { busy.delete(k); }
  }
  function keyboard(b: any, state: string) {
    const row = (t:string,op:string) => [{text:t,callback_data:`pp3:${op}:${b.id}`}];
    return {inline_keyboard: state==='recovery'?[row('Re-live batch','relive'),row('Preview list','list')]:state==='unlive'?[row('Preview list','list')]:[
      row('Publish batch to web','publish'),row('Preview list','list'),row('Discard','discard'),
    ]};
  }
  function summary(b: any, long=false) {
    const all = items(b.id);
    const list = all.slice(0,long?20:4).map((x:any,i:number)=>`${i+1}. ${JSON.parse(x.media).title}`).join('\n');
    return `${b.chat_title} · ${all.length} video${all.length===1?'':'s'}\n${list}${all.length>(long?20:4)?'\nBaaki Admin mein dekhein.':''}`.slice(0,3500);
  }
  // Daily catalog backup: the leader posts the secret-free catalog JSON (gzip) to PP_BACKUP_CHAT_ID once a day
  // (from PP_BACKUP_HOUR_IST, default 3 AM IST), replacing the previous backup message. Off-site insurance: even
  // if every node AND the shared DB are lost, the catalog survives in Telegram. No-op when the env chat is unset.
  let bakBusy = false;
  async function dailyBackup() {
    const chat = String(env.PP_BACKUP_CHAT_ID || '').trim();
    if (!d.enabled || !chat || bakBusy || !d.mainToken()) return;
    const ist = new Date(now() + 330 * 60_000);
    const day = ist.toISOString().slice(0, 10);
    if (ist.getUTCHours() < Number(env.PP_BACKUP_HOUR_IST ?? 3)) return;
    let prev: any = null; try { prev = JSON.parse(setting('catalog_backup') || 'null'); } catch {}
    if (prev?.day === day) return;
    bakBusy = true;
    try {
      const snap = snapshot();
      const vids = snap.items.filter((x: any) => x.kind === 'v').length;
      const name = `catalog-${day}.json.gz`;
      const gz = zlib.gzipSync(Buffer.from(JSON.stringify(snap)));
      const msg = await uploadDoc(d.mainToken(), chat, name, gz, `📦 Catalog backup — ${day} — ${vids} videos, ${snap.items.length - vids} PDFs`);
      if (msg > 0) {
        if (prev?.msg) await telegram(d.mainToken(), 'deleteMessage', { chat_id: chat, message_id: prev.msg }).catch(() => null);
        setSetting('catalog_backup', JSON.stringify({ day, msg, at: now() }));
        console.log(`[pp3] daily catalog backup posted to ${chat}: ${name} (${gz.length} bytes)`);
      }
    } catch (e) { console.error('[pp3] daily catalog backup failed', e); }
    finally { bakBusy = false; }
  }
  let sweepSig = ''; let sweepLogAt = 0;
  async function notices() {
    const lock = 'notices'; if (!d.enabled || busy.has(lock) || !d.mainToken()) return;
    busy.add(lock);
    try {
      const t=now(); const autos: string[] = [];
      // Greppable sweep visibility: log whenever the pending set changes (and once a minute while anything is
      // pending), so a staged batch that is not publishing always shows up in the logs with its state.
      const stagedNow = q("SELECT id,status,err,notified_at FROM staged_batches WHERE status IN ('staged','publishing') ORDER BY id").all();
      const sig = stagedNow.map((b:any)=>`${b.id}:${b.status}:${b.notified_at?1:0}:${b.err||''}`).join(' ');
      if (sig && (sig !== sweepSig || t - sweepLogAt > 60_000)) { sweepSig = sig; sweepLogAt = t; console.log(`[pp3] sweep: ${stagedNow.length} pending batch(es): ${sig}`); }
      for (const b of q("SELECT * FROM staged_batches WHERE status='staged' AND notified_at IS NULL AND updated_at<=? LIMIT 10").all(t-EPOCH_NOTICE)) {
        tx(() => { q('UPDATE staged_batches SET notified_at=? WHERE id=?').run(t,b.id); enqueue('staged',b); });
        const rd = reader(b.reader_id);
        if (rd && d.enabled && autoPublishOn(rd)) autos.push(b.id);
      }
      // owner imports never wait for a click: staged owner batches that were already announced (or stuck) are published now
      if (d.enabled && autoPublishOn({ id: ownImport })) {
        for (const b of q("SELECT id FROM staged_batches WHERE reader_id=? AND status='staged' AND (err IS NULL OR updated_at<=?) AND notified_at IS NOT NULL LIMIT 5").all(ownImport, t - 5 * 60_000)) if (!autos.includes(b.id)) autos.push(b.id);
      }
      for (const n of q("SELECT * FROM reader_notice WHERE state='pending' AND due<=? ORDER BY due LIMIT 8").all(t)) {
        const b = batch(n.batch_id);
        const r = b ? reader(b.reader_id) : null;
        const owner = d.owners().has(n.target);
        const team = !owner && n.kind==='staged' && !!(r?.enabled && r.role==='team_admin' && r.team_user_id===n.target);
        const extra = !owner && !team && n.kind==='staged' && !!b && (d.extraTargets?.(b,batchCourses(b)) || []).includes(n.target);
        const relevant = b && (owner||team||extra) && (n.kind==='staged' ? b.status==='staged' : b.status==='unlive' && b.offline);
        if (!relevant) { q("UPDATE reader_notice SET state='obsolete' WHERE id=?").run(n.id); continue; }
        q("UPDATE reader_notice SET state='sending' WHERE id=?").run(n.id);
        try {
          const title = n.kind==='recovery'?'Reader wapas online. Batch abhi hidden hai.':n.kind==='unlive'?'Reader unavailable. Batch website se hide hai; data safe hai.':(r && autoPublishOn(r) ? 'Naya batch mila. Auto publish chal raha hai (Discard abhi bhi kar sakte ho).' : 'Naya staged batch — abhi public nahi hai.');
          await telegram(team ? secret(r) : d.mainToken(),'sendMessage',{chat_id:n.target,text:`${title}\n\n${summary(b)}`,reply_markup:keyboard(b,n.kind)});
          q("UPDATE reader_notice SET state='sent' WHERE id=?").run(n.id);
        } catch (e) {
          if (e instanceof TelegramError && e.code===429 && e.after) q("UPDATE reader_notice SET state='pending',due=? WHERE id=?").run(now()+e.after*1000,n.id);
          else q("UPDATE reader_notice SET state=? WHERE id=?").run(e instanceof TelegramError && !e.uncertain?'failed':'unknown',n.id);
        }
      }
      // Auto publish runs after the heads-up message, so the team still hears about every batch.
      for (const id of autos) { const bb = batch(id); const rd = bb && reader(bb.reader_id); if (bb && rd && bb.status==='staged') { try { action(id,'publish',`auto:${rd.label}`); } catch (e) { const reason = e instanceof V3Error ? e.message : 'auto_publish_failed'; console.log(`[pp3] sweep: auto-publish blocked for ${id}: ${reason}`); try { events(reason, rd.id, id, null, 'auto'); } catch {} } } }
    } finally { busy.delete(lock); }
  }
  async function teamUpdate(r: any, cb: any) {
    const data = typeof cb?.data==='string' ? cb.data : '';
    const m = /^pp3:(list|publish|discard):([A-Za-z0-9_-]{16})$/.exec(data);
    const user = Number(cb?.from?.id);
    if (!m || !r.enabled || r.role!=='team_admin' || !r.team_user_id || r.team_user_id!==user || cb?.message?.chat?.type!=='private' || Number(cb.message.chat.id)!==user) return;
    const token=secret(r);
    try {
      const b=lookupBatch(m[2]);
      if (b.reader_id!==r.id) throw new V3Error('Batch not available',404);
      if (m[1]==='list') await telegram(token,'sendMessage',{chat_id:user,text:summary(b,true)});
      else action(b.id,m[1],`team:${r.label} (${r.team_user_id})`);
      await telegram(token,'answerCallbackQuery',{callback_query_id:cb.id,text:m[1]==='publish'?'Publish queued':'Done'});
    } catch (e) { await telegram(token,'answerCallbackQuery',{callback_query_id:cb.id,text:e instanceof V3Error?e.message:'Try Admin'}).catch(()=>null); }
  }
  async function mainUpdate(u: any): Promise<boolean> {
    if (!d.enabled) return false;
    if (d.onMainMessage && await d.onMainMessage(u).catch(()=>false)) return true;
    const cb = u?.callback_query;
    const data = typeof cb?.data==='string' ? cb.data : '';
    if (data.startsWith('pp3:')) {
      const m = /^pp3:(list|publish|discard|relive):([A-Za-z0-9_-]{16})$/.exec(data);
      const owner = Number(cb?.from?.id);
      if (!m || cb?.message?.chat?.type!=='private' || Number(cb.message.chat.id)!==owner) return true;
      const batchRow = batch(m[2]);
      if (!d.owners().has(owner) && !(batchRow && d.canAct?.(owner,batchRow,batchCourses(batchRow)))) return true;
      try {
        const b = lookupBatch(m[2]);
        if (m[1]==='list') await telegram(d.mainToken(),'sendMessage',{chat_id:owner,text:summary(b,true)});
        else action(b.id,m[1],d.owners().has(owner)?`main-owner:${owner}`:`team:${owner}`);
        await telegram(d.mainToken(),'answerCallbackQuery',{callback_query_id:cb.id,text:m[1]==='publish'?'Publish queued':m[1]==='list'?'List sent':'Done'});
      } catch (e) { await telegram(d.mainToken(),'answerCallbackQuery',{callback_query_id:cb.id,text:e instanceof V3Error?e.message:'Please try Admin'}).catch(()=>null); }
      return true;
    }
    if (u?.my_chat_member) { noteJoin(u); return false; }
    const m = u?.message, owner = Number(m?.from?.id);
    if (m?.chat?.type!=='private' || Number(m.chat.id)!==owner || !d.owners().has(owner)) return false;
    const cmd = /^\/(scan|backfill|stage)(?:@[a-z0-9_]+)?(?:\s|$)/i.exec(String(m.text||''));
    // Restored behaviour: a video the owner sends/forwards to the bot goes live at once (pp2 path: caption -> course/subject,
    // copy to storage, listed). Review staging is only for the explicit /stage command, or everywhere with PP_STAGE_OWNER_DM=1.
    const direct = process.env.PP_STAGE_OWNER_DM === '1' ? (m?.video || m?.document) : null;
    if (!cmd && !direct) return false;
    const key = cmd?.[1]?.toLowerCase();
    const candidate = direct ? m : key==='stage' ? m.reply_to_message : null;
    if (candidate && (candidate.video || videoFromUpdate({message:candidate}) || candidate.has_protected_content)) {
      const t = now();
      let user = reader(ownImport);
      if (!user) q(`INSERT INTO reader_bots(id,label,token_env,chat_ids,heartbeat_s,stale_s,health,last_ok)
        VALUES(?,?,'',?,60,180,'healthy',?)`).run(ownImport,'Owner imports',JSON.stringify([String(owner)]),t);
      else if (!chats(user).includes(String(owner))) q('UPDATE reader_bots SET chat_ids=? WHERE id=?').run(JSON.stringify([...chats(user),String(owner)]),ownImport);
      const ok = ingest(ownImport,{message:candidate},true);
      if (!direct || !ok) await telegram(d.mainToken(),'sendMessage',{chat_id:owner,text:ok?'Video staged. Website par publish se pehle preview kar lo.':'Video stage nahi hui (duplicate, unsupported, ya protected).'}).catch(()=>null);
    } else if (cmd) {
      await telegram(d.mainToken(),'sendMessage',{chat_id:owner,text:'Purani videos ke liye sirf apni ya permission-wali video bot ke private chat mein bhejo. Video pehle review ke liye stage hogi. Telegram jo history bot ko nahi deta, usko automatically read nahi karte.'}).catch(()=>null);
    } else return false;
    return true;
  }
  function snapshot() {
    // SQLite query handles never serialize auth sessions, env values, readers' raw payloads, or user analytics.
    return { version:3, format:'rojgar-bull-catalog', exportedAt:new Date(now()).toISOString(),
      settings:q("SELECT k,v FROM kv WHERE k IN ('site','slides') ORDER BY k").all(),
      nodes:q('SELECT * FROM nodes ORDER BY parent,ord,id').all(),
      items:q(`SELECT id,kind,folder,ord,title,descr,dur,size,mime,w,h,fuid,schat,smsg,hidden,removed,created,seq FROM items ORDER BY folder,ord,id`).all(),
      batchOwnership:q('SELECT b.id,b.status,i.item_id FROM staged_batches b JOIN staged_items i ON i.batch_id=b.id WHERE i.item_id IS NOT NULL AND b.status<>\'discarded\'').all(),
    };
  }
  const wrap = (f:(req:any,res:any)=>any) => async (req:any,res:any) => {
    if (!d.requireOwner?.(req,res)) return;
    try { const v=await f(req,res); if (!res.headersSent) res.json({ok:true,...v}); }
    catch (e) { if (!res.headersSent) res.status(e instanceof V3Error?e.status:500).json({ok:false,error:e instanceof V3Error?e.message:'Operation could not finish'}); }
  };
  if (d.app) {
    const a=d.app, base='/api/admin/v3';
    a.post('/api/v3/reader-events/:id', (req:any,res:any)=>{
      res.set('Cache-Control','no-store');
      try { res.json({ok:true,...receiveRelay(req.params.id,req.get('x-rojgar-timestamp'),req.get('x-rojgar-signature'),req.rojgarRelayRaw,req.body)}); }
      catch(e) { res.status(e instanceof V3Error?e.status:500).json({ok:false,error:e instanceof V3Error?e.message:'Unable to accept event'}); }
    });
    a.get(base+'/readers',wrap(()=>({ readOnly:!d.enabled,
      readers:q('SELECT * FROM reader_bots ORDER BY label').all().map(ownerView),
      batches:q(`SELECT b.*, (SELECT count(*) FROM staged_items WHERE batch_id=b.id) AS n FROM staged_batches b
        ORDER BY b.updated_at DESC LIMIT 150`).all().map((b:any)=>batchView(b,b.n)),
      sources:q('SELECT chat_id AS chatId,title,chat_type AS type,state,updated_at AS updatedAt FROM source_chats ORDER BY updated_at DESC LIMIT 100').all(),
    })));
    a.post(base+'/readers',wrap(r=>({reader:addReader(r.body)})));
    // owner adds a helper bot by its raw token from the admin panel: stored encrypted, registered, checked
    a.post(base+'/readers/dynamic',wrap(r=>({reader:addDynamicReader({ label:String(r.body?.label||''), chatIds:Array.isArray(r.body?.chatIds)?r.body.chatIds:[], token:String(r.body?.token||''), by:Number(r.ppAdmin?.id||0) })})));
    a.post(base+'/readers/:id',wrap(async r=>{
      if (r.body?.action==='remove') { removeReader(r.params.id); return {removed:true}; }
      const v=configureReader(r.params.id,r.body?.action);
      if (d.enabled && r.body?.action==='check') await checkAndPoll(r.params.id);
      return {reader:ownerView(reader(v.id))};
    }));
    a.get(base+'/batches/:id',wrap(req=>({batch:batchView(lookupBatch(req.params.id)),items:items(req.params.id).map(itemView)})));
    a.post(base+'/batches/:id',wrap(req=>({batch:action(req.params.id,req.body?.action,`web-owner:${String(req.ppAdmin?.id || 'verified')}`)})));
    a.get(base+'/gaps',wrap(()=>({gaps:gapData()})));
    a.get(base+'/activity',wrap(()=>({events:q(`SELECT id,at,type,reader_id AS readerId,batch_id AS batchId,count,actor FROM reader_bot_events ORDER BY id DESC LIMIT 120`).all()})));
    a.get(base+'/backup',wrap((_req,res)=>{res.set('Content-Disposition','attachment; filename="rojgar-bull-catalog.json"'); res.json(snapshot());}));
  }
  /** Video numbers (the "#122/963" part of captions) per course: which numbers are missing or repeated. The total is never used. */
  function gapData(courses: string[] | null = null) {
    const nodeRows = new Map<string, any>(q('SELECT id,parent,name FROM nodes').all().map((n: any) => [n.id, n]));
    const rootOf = (id: string | null) => { let n = id ? nodeRows.get(id) : null, guard = 0; while (n?.parent && guard++ < 10) n = nodeRows.get(n.parent); return n; };
    const per = new Map<string, number[]>();
    for (const it of q('SELECT folder,seq FROM items WHERE removed=0 AND seq IS NOT NULL').all()) {
      const root = rootOf(it.folder); if (!root) continue;
      (per.get(root.name) || per.set(root.name, []).get(root.name)!).push(it.seq);
    }
    const want = courses ? new Set(courses.map(c => c.toLowerCase().replace(/\s+/g, ' ').trim())) : null;
    const out: Array<{ course: string } & NonNullable<ReturnType<typeof findGaps>>> = [];
    for (const [course, seqs] of per) {
      if (want && !want.has(course.toLowerCase().replace(/\s+/g, ' ').trim())) continue;
      const g = findGaps(seqs); if (g) out.push({ course, ...g });
    }
    return out.sort((a, b) => a.course.localeCompare(b.course));
  }
  function gapReport(courses: string[] | null = null): string {
    if (courses && !courses.length) return 'No batch registered for you yet. Use /mybatch <course name>.';
    const rows = gapData(courses);
    if (!rows.length) return 'No numbered videos found yet (captions like #001/509 are needed).';
    return rows.slice(0, 20).map(r => {
      const miss = r.missing.length ? `missing ${r.missing.slice(0, 30).join(', ')}${r.missing.length > 30 ? ' …+' + (r.missing.length - 30) : ''}` : 'no missing numbers';
      const dup = r.duplicates.length ? `; repeated ${r.duplicates.slice(0, 15).join(', ')}` : '';
      return `${r.course}: ${r.count} videos, numbers ${r.first}-${r.last}, ${miss}${dup}`;
    }).join('\n').slice(0, 3500);
  }
  function setAutoPublish(on: boolean) { setSetting('auto_publish', on ? '1' : '0'); }
  function getAutoPublish() { return (setting('auto_publish') ?? (d.autoPublishDefault ? '1' : '0')) === '1'; }
  let running = false;
  function tick() {
    if (!d.enabled || running) return;
    running = true;
    return (async () => {
      try {
        const t = now();
        const due = q("SELECT id FROM reader_bots WHERE enabled=1 AND id<>'owner_import' AND next_poll<=? AND (last_check IS NULL OR last_check + 1000*heartbeat_s<=?) ORDER BY coalesce(last_check,0),id LIMIT 16").all(t,t).filter((r:any)=>!busy.has(r.id)).slice(0,4);
        // Poll delivery checks in the background; a slow or denied chat never blocks watchdog visibility.
        for (const r of due) void checkAndPoll(r.id).catch(()=>null);
        for (const b of q("SELECT id FROM staged_batches WHERE status='publishing' AND retry_at<=? ORDER BY updated_at LIMIT 2").all(t)) {
          await publishQueued(b.id); // pace all readers' writes to the same approved storage
        }
        await notices();
        await dailyBackup();
      } finally { running = false; }
    })().catch(()=>null);
  }
  return { addReader, addDynamicReader, removeReader, readerList: () => q("SELECT * FROM reader_bots WHERE id<>'owner_import' AND coalesce(reason,'')<>'removed_by_owner' ORDER BY label").all().map((r: any) => ({ ...ownerView(r), dynamic: !!r.secret_id })), ingest, configureReader, action, tick, mainUpdate, gapReport, gapData, setAutoPublish, getAutoPublish, checkAndPoll, publishQueued, notices, snapshot, receiveRelay,
    status:(id:string)=>ownerView(lookupReader(id)), list:(id:string)=>({batch:batchView(lookupBatch(id)),items:items(id).map(itemView)}) };
}
