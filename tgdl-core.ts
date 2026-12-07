// Standalone "Download with Telegram" service core. Runs the same bot (pptgdl.ts) and the same shared store (ppdl.ts:
// name, quota, earn, tokens) against the SAME Postgres the site uses, so there is one source of truth and no duplicate
// quota. The only thing it asks the site for is config (site name, join gate) and video lookup, over HTTPS with the
// secret derived from the bot token. The webhook path and secret match the site nodes, so Telegram can be pointed at
// either with one setWebhook call and nothing else changes.
import crypto from 'node:crypto';
import http from 'node:http';
import { createDlStore, type SqlConn } from './ppdl.js';
import { createTgTokens, createTgDlBot, type TgDlMedia } from './pptgdl.js';

export interface TgSvcOpts {
  connect: () => Promise<SqlConn>;
  token: string;
  hubUrl: string;            // site origin that serves /api/tgdl/conf, e.g. https://rojgarpro.cc.cd
  fetchImpl?: typeof fetch;
  api?: (method: string, body: any) => Promise<any>;
  log?: (...a: any[]) => void;
  now?: () => number;
}
export const tgSecret = (token: string) => crypto.createHmac('sha256', token || 'x').update('tgdl-hook-v1').digest('hex').slice(0, 48);

export function createTgSvc(o: TgSvcOpts) {
  const f = o.fetchImpl || fetch;
  const log = o.log || ((...a: any[]) => console.log(...a));
  const secret = tgSecret(o.token);
  const hub = o.hubUrl.replace(/\/+$/, '');
  let conf: { siteName: string; siteUrl: string; gate: any } = { siteName: 'Rojgar Bull', siteUrl: hub, gate: null };
  let confAt = 0, confOk = false;
  const mediaCache = new Map<string, { at: number; v: TgDlMedia | null }>();
  async function hubGet(q = ''): Promise<any> {
    const r = await f(`${hub}/api/tgdl/conf${q}`, { headers: { 'x-tgdl-secret': secret }, signal: AbortSignal.timeout(10_000) });
    if (!r.ok) throw new Error('hub ' + r.status);
    return r.json();
  }
  async function refreshConf() {
    try { const d = await hubGet(); conf = { siteName: String(d.siteName || conf.siteName), siteUrl: String(d.siteUrl || conf.siteUrl), gate: d.gate || null }; confAt = Date.now(); confOk = true; }
    catch (e: any) { log('[tgdl-svc] conf refresh failed', String(e?.message || e).slice(0, 100)); }
  }
  const store = createDlStore(o.connect, o.now);
  const tokens = createTgTokens(o.connect, o.now);
  const bot = createTgDlBot({
    token: () => o.token, store: store as any, tokens,
    media: async (id: string) => {
      const c = mediaCache.get(id);
      if (c && Date.now() - c.at < 10 * 60_000 && c.v) return c.v;
      try { const d = await hubGet('?media=' + encodeURIComponent(id)); const v = d.media || null; mediaCache.set(id, { at: Date.now(), v }); if (mediaCache.size > 500) mediaCache.clear(); return v; }
      catch (e: any) { log('[tgdl-svc] media lookup failed', String(e?.message || e).slice(0, 100)); return c?.v || null; }
    },
    gate: () => conf.gate, siteUrl: () => conf.siteUrl, siteName: () => conf.siteName, api: o.api, log: (...a: any[]) => log(...a), now: o.now,
  });
  const handler = (req: http.IncomingMessage, res: http.ServerResponse) => {
    const url = String(req.url || '').split('?')[0];
    if (req.method === 'GET' && (url === '/health' || url === '/')) {
      res.setHeader('content-type', 'application/json');
      return void res.end(JSON.stringify({ ok: true, service: 'tgdl', confOk, confAgeS: confAt ? Math.round((Date.now() - confAt) / 1000) : null }));
    }
    if (req.method === 'POST' && url === '/api/tgdl/hook') {
      const h = Buffer.from(String(req.headers['x-telegram-bot-api-secret-token'] || '')), w = Buffer.from(secret);
      if (h.length !== w.length || !crypto.timingSafeEqual(h, w)) { res.statusCode = 403; return void res.end(); }
      let body = ''; let big = false;
      req.on('data', (c) => { body += c; if (body.length > 256_000) { big = true; req.destroy(); } });
      req.on('end', () => {
        if (big) return;
        res.statusCode = 200; res.setHeader('content-type', 'application/json'); res.end('{"ok":true}'); // answer fast; Telegram retries on slow replies
        let u: any = null; try { u = JSON.parse(body); } catch {}
        if (u) { if (Date.now() - confAt > 60_000) void refreshConf(); void bot.handle(u); }
      });
      return;
    }
    res.statusCode = 404; res.end();
  };
  return { handler, refreshConf, bot, store, tokens, secret, conf: () => conf };
}
