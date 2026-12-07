// "Download with Telegram": a small webhook bot that delivers a video into the user's chat with Bot API copyMessage.
// Telegram moves the bytes (server-to-server), so no download traffic goes through our nodes. State lives in the
// shared PG (tokens + the same download quota as the web path). Only /start <token> does anything; everything else
// gets one short reply. No polling: Telegram POSTs to /api/tgdl/hook (secret header), any node can answer.
import crypto from 'node:crypto';
import type { SqlConn } from './ppdl.js';

export interface TgDlMedia { title: string; chatId: string; msgId: number }
export interface TgDlDeps {
  token: () => string;
  /** shared download store (quota) */
  store: { grant: (uid: string, media: string) => Promise<any>; refund: (uid: string, media: string, src?: string) => Promise<void>; me: (uid: string) => Promise<any> };
  tokens: TgTokens;
  media: (id: string) => TgDlMedia | null | Promise<TgDlMedia | null>;
  gate: () => { url: string; text: string; msg: string } | null;
  siteUrl: () => string;
  siteName: () => string;
  api?: (method: string, body: any) => Promise<any>;
  log?: (...a: any[]) => void;
  now?: () => number;
}

export const TOKEN_TTL_MS = 30 * 60 * 1000;
const TOKEN_RE = /^[A-Za-z0-9_-]{16,40}$/;

const SCHEMA = [
  `CREATE TABLE IF NOT EXISTS cl_tg_links(uid TEXT PRIMARY KEY, tg_id TEXT NOT NULL, tg_user TEXT NOT NULL DEFAULT '', first_ms BIGINT NOT NULL, last_ms BIGINT NOT NULL, downloads INTEGER NOT NULL DEFAULT 0)`,
  `CREATE TABLE IF NOT EXISTS cl_tgdl_tokens(token TEXT PRIMARY KEY, uid TEXT NOT NULL, name TEXT NOT NULL, media TEXT NOT NULL, created_ms BIGINT NOT NULL, used_ms BIGINT NOT NULL DEFAULT 0)`,
  `CREATE INDEX IF NOT EXISTS cl_tgdl_tokens_at ON cl_tgdl_tokens(created_ms)`,
];

/** One-time start tokens: created by the website (/api/dl/tg-start), claimed once by the bot. */
export function createTgTokens(connect: () => Promise<SqlConn>, now: () => number = Date.now) {
  let ok = false;
  async function withConn<T>(f: (c: SqlConn) => Promise<T>): Promise<T> {
    const c = await connect();
    try { if (!ok) { for (const s of SCHEMA) await c.query(s); ok = true; } return await f(c); } finally { try { await c.end(); } catch {} }
  }
  return {
    async create(uid: string, name: string, media: string) {
      const token = crypto.randomBytes(18).toString('base64url');
      await withConn(async (c) => {
        const t = now();
        await c.query('INSERT INTO cl_tgdl_tokens(token,uid,name,media,created_ms,used_ms) VALUES($1,$2,$3,$4,$5,0)', [token, uid, name, media, t]);
        await c.query('DELETE FROM cl_tgdl_tokens WHERE created_ms < $1', [t - 24 * 3600_000]);
      });
      return token;
    },
    /** Looks the token up without using it. */
    async peek(token: string) {
      if (!TOKEN_RE.test(token)) return null;
      return withConn(async (c) => {
        const r = (await c.query('SELECT * FROM cl_tgdl_tokens WHERE token=$1', [token])).rows[0];
        if (!r) return null;
        return { uid: String(r.uid), name: String(r.name), media: String(r.media), expired: now() - Number(r.created_ms) > TOKEN_TTL_MS, used: Number(r.used_ms) > 0 };
      });
    },
    /** Atomic single use: returns the row once, then null. */
    async claim(token: string) {
      if (!TOKEN_RE.test(token)) return null;
      return withConn(async (c) => {
        const t = now();
        const r = await c.query('UPDATE cl_tgdl_tokens SET used_ms=$2 WHERE token=$1 AND used_ms=0 AND created_ms >= $3 RETURNING uid,name,media', [token, t, t - TOKEN_TTL_MS]);
        const row = r.rows[0];
        return row ? { uid: String(row.uid), name: String(row.name), media: String(row.media) } : null;
      });
    },
    /** Remember which Telegram account a web user (name) used, and count delivered videos. Same DB as the web quota. */
    async link(uid: string, tgId: string, tgUser: string) {
      await withConn(async (c) => {
        const t = now();
        const r = await c.query('UPDATE cl_tg_links SET tg_id=$2, tg_user=$3, last_ms=$4 WHERE uid=$1', [uid, tgId, tgUser, t]);
        if (!r.rowCount) { try { await c.query('INSERT INTO cl_tg_links(uid,tg_id,tg_user,first_ms,last_ms,downloads) VALUES($1,$2,$3,$4,$5,0)', [uid, tgId, tgUser, t, t]); } catch { /* raced */ } }
      });
    },
    async delivered(uid: string) { await withConn(async (c) => { await c.query('UPDATE cl_tg_links SET downloads=downloads+1, last_ms=$2 WHERE uid=$1', [uid, now()]); }); },
    /** Give the token back after a failed delivery so the user can tap again. */
    async release(token: string) { await withConn(async (c) => { await c.query('UPDATE cl_tgdl_tokens SET used_ms=0 WHERE token=$1', [token]); }); },
  };
}
export type TgTokens = ReturnType<typeof createTgTokens>;

const esc = (s: string) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');

export function createTgDlBot(d: TgDlDeps) {
  const log = d.log || (() => {});
  const now = d.now || Date.now;
  const api = d.api || (async (method: string, body: any) => {
    const r = await fetch(`https://api.telegram.org/bot${d.token()}/${method}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body), signal: AbortSignal.timeout(25_000) });
    return r.json().catch(() => ({ ok: false, description: 'bad json' }));
  });
  const recent = new Map<number, number>(); // update_id dedupe (Telegram retries on a slow answer)
  const cool = new Map<string, number>();   // per-user spam guard
  const busy = new Set<string>();           // one delivery at a time per user

  const say = (chat: number, text: string, extra: any = {}) => api('sendMessage', { chat_id: chat, text, parse_mode: 'HTML', disable_web_page_preview: true, ...extra });

  /** Public channel gates can be verified (bot must be a member/admin there). Invite links cannot: honor system. */
  function gateChat(url: string): string {
    const m = String(url || '').match(/(?:t\.me\/|^@)([A-Za-z][A-Za-z0-9_]{3,31})\/?$/);
    return m ? '@' + m[1] : '';
  }
  async function gateState(userId: number): Promise<'open' | 'closed' | 'unverifiable'> {
    const g = d.gate(); if (!g) return 'open';
    const chat = gateChat(g.url); if (!chat) return 'unverifiable';
    const r = await api('getChatMember', { chat_id: chat, user_id: userId });
    if (!r?.ok) return 'unverifiable';
    return ['member', 'administrator', 'creator', 'restricted'].includes(String(r.result?.status)) ? 'open' : 'closed';
  }

  async function sendGate(chat: number, token: string, verifiable: boolean) {
    const g = d.gate()!;
    const rows: any[] = [[{ text: '🔔 ' + (g.text || 'Join karein'), url: g.url }], [{ text: '✅ Maine join kar liya', callback_data: 'ok:' + token }]];
    await say(chat, esc(g.msg || 'Video pane ke liye pehle hamara channel join karein, phir neeche ✅ dabayein.') + (verifiable ? '' : ''), { reply_markup: { inline_keyboard: rows } });
  }

  async function idle(chat: number) {
    const site = d.siteUrl();
    await say(chat, `Is bot me sirf website se chuna hua video milta hai.\n\nVideo ke liye <b>${esc(d.siteName())}</b> website par jaakar video ke upar <b>Download → Telegram</b> chunein.`,
      site ? { reply_markup: { inline_keyboard: [[{ text: '🌐 Website kholein', url: site }]] } } : {});
  }

  async function deliver(chat: number, userId: number, token: string, fromCallback: boolean, tgUser = '') {
    const key = String(userId);
    if (busy.has(key)) return;
    const peek = await d.tokens.peek(token);
    if (!peek) return void say(chat, 'Ye link sahi nahi hai. Website se dobara Download → Telegram dabayein.');
    if (peek.used) return void say(chat, 'Ye link pehle hi use ho chuka hai. Dobara chahiye to website se naya link banayein.');
    if (peek.expired) return void say(chat, 'Ye link purana ho gaya (30 min). Website se dobara Download → Telegram dabayein.');
    const g = d.gate();
    if (g) {
      const st = await gateState(userId);
      if (st === 'closed') return void sendGate(chat, token, true);
      if (st === 'unverifiable' && !fromCallback) return void sendGate(chat, token, false); // invite-link gate: one tap of "joined"
    }
    const m = await d.media(peek.media);
    if (!m) return void say(chat, 'Ye video abhi available nahi hai.');
    busy.add(key);
    let granted = false, claimed = false, gsrc = '';
    try {
      const row = await d.tokens.claim(token);
      if (!row) return void say(chat, 'Ye link pehle hi use ho chuka hai.');
      claimed = true;
      await d.tokens.link(row.uid, String(userId), tgUser).catch(() => {});
      await say(chat, `Hello <b>${esc(row.name)}</b>, aapka video "<b>${esc(m.title)}</b>" taiyar kiya ja raha hai, please wait…`);
      const gr = await d.store.grant(row.uid, 'tg:' + row.media); // 'tg:' marks the channel in the shared download history
      if (!gr?.ok) {
        const why = gr?.error === 'blocked' ? 'Ye account block hai.' : gr?.error === 'need_register' ? 'Pehle website par naam likhein.' : 'Aaj ke download credits khatam ho gaye.';
        await d.tokens.release(token).catch(() => {});
        return void say(chat, '⚠️ ' + why);
      }
      granted = true; gsrc = String(gr.src || '');
      const cp = await api('copyMessage', { chat_id: chat, from_chat_id: m.chatId, message_id: m.msgId, caption: m.title.slice(0, 900), disable_notification: false });
      if (!cp?.ok) {
        log('[tgdl] copyMessage failed', String(cp?.description || '').slice(0, 160), 'from', m.chatId, m.msgId);
        await d.store.refund(row.uid, 'tg:' + row.media, gsrc).catch(() => {}); granted = false;
        await d.tokens.release(token).catch(() => {});
        return void say(chat, '⚠️ Video abhi bhej nahi paya. Aapka credit wapas kar diya hai, thodi der baad dobara try karein.');
      }
      await d.tokens.delivered(row.uid).catch(() => {});
      let extra = '';
      try {
        const me: any = await d.store.me(row.uid); const site = d.siteUrl();
        if (me?.refCode && site) extra = `\n\n🎁 Dost ko bhejo, har naye dost par <b>+${Number(me.earn?.earn_ref ?? 5)}</b> downloads: ${site}/?ref=${me.refCode}\n⏱ Padhai se bhi milte hain: har ghante ke dekhne par <b>+${Number(me.earn?.earn_watch_per_hr ?? 1)}</b> (roz max ${Number(me.earn?.earn_watch_max_day ?? 5)}).`;
      } catch {}
      await say(chat, `✅ Video bhej diya. Aapke bache hue downloads: <b>${Math.max(0, Number(gr.left) || 0)}</b> (kamaye hue ${Math.max(0, Number(gr.earned) || 0)} + aaj ke ${Math.max(0, Number(gr.daily) || 0)})` + extra);
    } catch (e: any) {
      log('[tgdl] deliver error', String(e?.message || e).slice(0, 160));
      if (granted) await d.store.refund((peek as any).uid, 'tg:' + peek.media, gsrc).catch(() => {});
      if (claimed) await d.tokens.release(token).catch(() => {});
      await say(chat, '⚠️ Kuch dikkat aayi. Credit wapas hai, thodi der baad dobara try karein.').catch(() => {});
    } finally { busy.delete(key); }
  }

  return {
    /** Entry point for one Telegram update. Never throws. */
    async handle(u: any): Promise<void> {
      try {
        const id = Number(u?.update_id || 0);
        if (id) { if (recent.has(id)) return; recent.set(id, now()); if (recent.size > 2000) { for (const k of [...recent.keys()].slice(0, 1000)) recent.delete(k); } }
        const cb = u?.callback_query;
        if (cb) {
          const chat = Number(cb.message?.chat?.id || cb.from?.id);
          await api('answerCallbackQuery', { callback_query_id: cb.id });
          const data = String(cb.data || '');
          if (data.startsWith('ok:') && chat) await deliver(chat, Number(cb.from.id), data.slice(3), true, String(cb.from.username || ''));
          return;
        }
        const msg = u?.message;
        if (!msg || msg.chat?.type !== 'private' || !msg.from || msg.from.is_bot) return; // private chats only
        const chat = Number(msg.chat.id), uid = String(msg.from.id);
        const t = now(); if (t - (cool.get(uid) || 0) < 2500) return; cool.set(uid, t); if (cool.size > 5000) cool.clear();
        const m = String(msg.text || '').match(/^\/start(?:@\w+)?\s+([A-Za-z0-9_-]{16,40})\s*$/);
        if (m) return void (await deliver(chat, Number(msg.from.id), m[1], false, String(msg.from.username || '')));
        await idle(chat);
      } catch (e: any) { log('[tgdl] handle error', String(e?.message || e).slice(0, 160)); }
    },
    api,
  };
}
export type TgDlBot = ReturnType<typeof createTgDlBot>;
