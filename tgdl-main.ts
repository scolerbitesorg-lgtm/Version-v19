// Entry for the standalone download bot. Env: DATABASE_URL (the site's shared Postgres), PP_TGDL_BOT_TOKEN, PP_HUB_URL (site origin),
// PORT (default 8080). Commands: `node tgdl.cjs` runs the service; `node tgdl.cjs set-webhook https://this-service-origin` points
// Telegram at it; `node tgdl.cjs set-webhook https://rojgarpro.cc.cd` rolls back to the site nodes (same path, same secret).
import http from 'node:http';
import { createTgSvc, tgSecret } from './tgdl-core.js';

const token = String(process.env.PP_TGDL_BOT_TOKEN || '').trim();
const dbUrl = String(process.env.DATABASE_URL || '').trim();
const hubUrl = String(process.env.PP_HUB_URL || '').trim();

async function tg(method: string, body: any) {
  const r = await fetch(`https://api.telegram.org/bot${token}/${method}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body), signal: AbortSignal.timeout(25_000) });
  return r.json();
}
async function main() {
  if (!token) { console.error('PP_TGDL_BOT_TOKEN missing'); process.exit(1); }
  if (process.argv[2] === 'set-webhook') {
    const base = String(process.argv[3] || '').replace(/\/+$/, '');
    if (!/^https:\/\//.test(base)) { console.error('usage: set-webhook https://origin'); process.exit(1); }
    const r: any = await tg('setWebhook', { url: base + '/api/tgdl/hook', secret_token: tgSecret(token), allowed_updates: ['message', 'callback_query'], drop_pending_updates: false, max_connections: 20 });
    console.log(JSON.stringify({ ok: r.ok, description: r.description || '', url: base + '/api/tgdl/hook' }));
    const w: any = await tg('getWebhookInfo', {}); console.log(JSON.stringify({ url: w.result?.url, pending: w.result?.pending_update_count, lastError: w.result?.last_error_message || '' }));
    return;
  }
  if (!dbUrl || !hubUrl) { console.error('DATABASE_URL and PP_HUB_URL are required'); process.exit(1); }
  const connect = async () => {
    const mod: any = await import('pg'); const Client = (mod.default || mod).Client;
    const c = new Client({ connectionString: dbUrl, connectionTimeoutMillis: 30_000, query_timeout: 60_000 });
    c.on('error', () => {}); await c.connect(); return c;
  };
  const svc = createTgSvc({ connect, token, hubUrl });
  await svc.refreshConf();
  setInterval(() => { void svc.refreshConf(); }, 5 * 60_000).unref();
  const port = Number(process.env.PORT) || 8080;
  const server = http.createServer(svc.handler);
  server.requestTimeout = 30_000;
  server.listen(port, '0.0.0.0', () => console.log(`[tgdl-svc] listening on :${port}`));
}
void main();
