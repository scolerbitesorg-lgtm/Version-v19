// ===== Download accounts + quota (Dec 2026) =====
// Name-only permanent login: the anonymous device id (pp_uid, already in the browser) claims a unique
// display name. Quota state lives in the SHARED Postgres (cl_* tables), so a user's account and
// downloads-left are the same no matter which node serves them; without a cluster DB it falls back to
// a local sqlite (single-node installs). The quota gates the download button, not playback: streaming
// stays free for everyone.
import crypto from 'node:crypto';

export interface SqlConn { query(text: string, params?: any[]): Promise<{ rows: any[]; rowCount?: number | null }>; end(): Promise<void>; }
export interface DlDeps {
  app: any;
  connect: () => Promise<SqlConn>;
  requireAdmin: (req: any, res: any) => boolean;
  shieldOk: (req: any) => boolean;
  mediaExists: (id: string) => boolean;
  /** full, ready-to-open download URL (download-node base + short-lived ticket) */
  issueDownloadUrl: (id: string, uid?: string) => string;
  now?: () => number;
  log?: (...a: any[]) => void;
}

const SCHEMA = [
  `CREATE TABLE IF NOT EXISTS cl_users(uid TEXT PRIMARY KEY, name TEXT NOT NULL, name_lc TEXT UNIQUE NOT NULL, created_ms BIGINT NOT NULL, used INTEGER NOT NULL DEFAULT 0, bonus INTEGER NOT NULL DEFAULT 0, blocked INTEGER NOT NULL DEFAULT 0, last_ms BIGINT NOT NULL)`,
  `CREATE TABLE IF NOT EXISTS cl_dl_settings(k TEXT PRIMARY KEY, v TEXT)`,
  `CREATE TABLE IF NOT EXISTS cl_dl_ledger(uid TEXT NOT NULL, at_ms BIGINT NOT NULL, media TEXT NOT NULL)`,
  `CREATE INDEX IF NOT EXISTS cl_dl_ledger_at ON cl_dl_ledger(at_ms)`,
  // Points model (daily + earned): spent = earned points used (earned = cl_users.bonus - spent, permanent); d_day/d_used = daily points used on that IST day (reset every IST midnight, never accumulate); w_day/w_s = watch seconds today.
  `CREATE TABLE IF NOT EXISTS cl_pts(uid TEXT PRIMARY KEY, spent INTEGER NOT NULL DEFAULT 0, d_day TEXT NOT NULL DEFAULT '', d_used INTEGER NOT NULL DEFAULT 0, w_day TEXT NOT NULL DEFAULT '', w_s BIGINT NOT NULL DEFAULT 0)`,
  `CREATE TABLE IF NOT EXISTS cl_earn(uid TEXT PRIMARY KEY, ref_code TEXT UNIQUE, watch_s BIGINT NOT NULL DEFAULT 0, day TEXT NOT NULL DEFAULT '', earned_day INTEGER NOT NULL DEFAULT 0, earned_total INTEGER NOT NULL DEFAULT 0, ref_by TEXT, ref_paid INTEGER NOT NULL DEFAULT 0, refs INTEGER NOT NULL DEFAULT 0)`,
];
// Earning (all admin-configurable, stored in cl_dl_settings): watch time -> credits, referrals -> credits.
const EARN_DEFAULTS = { earn_watch_per_hr: 1, earn_watch_max_day: 5, earn_ref: 5, earn_ref_max: 50 };
export type EarnCfg = typeof EARN_DEFAULTS;
const EARN_KEYS = Object.keys(EARN_DEFAULTS);
const istDay = (t: number) => new Date(t + 19800000).toISOString().slice(0, 10);
const refCodeOf = (uid: string) => crypto.createHash('sha256').update('ref1:' + uid).digest('base64url').replace(/[^A-Za-z0-9]/g, '').slice(0, 10);
const UID_RE = /^[A-Za-z0-9_-]{20,40}$/;
const NAME_RE = /^[\p{L}\p{N}][\p{L}\p{N} ._'-]{1,29}$/u; // display name, 2-30 chars
const LEDGER_KEEP_MS = 30 * 24 * 3600 * 1000;

/** node:sqlite adapter over the $1-style SqlConn interface (local fallback when no cluster DB). */
export function sqliteConn(db: any): SqlConn {
  return {
    async query(text: string, params: any[] = []) {
      const order: number[] = [];
      const sql = text.replace(/\$(\d+)/g, (_m: string, n: string) => { order.push(Number(n) - 1); return '?'; });
      const reordered = order.map((i) => params[i]);
      if (/^\s*(SELECT|WITH|PRAGMA)/i.test(sql) || /RETURNING/i.test(sql)) return { rows: db.prepare(sql).all(...reordered), rowCount: null };
      const r = db.prepare(sql).run(...reordered);
      return { rows: [], rowCount: Number(r.changes) };
    },
    async end() {},
  };
}

export function createDlStore(connect: () => Promise<SqlConn>, now: () => number = Date.now) {
  let schemaOk = false;
  let userHook: ((uid: string) => void) | null = null; // live updates: called after any change to one user's points
  const poke = (uid: string) => { try { userHook?.(uid); } catch {} };
  async function ensure(c: SqlConn) {
    if (schemaOk) return;
    for (const s of SCHEMA) await c.query(s);
    schemaOk = true;
  }
  async function withConn<T>(f: (c: SqlConn) => Promise<T>): Promise<T> {
    const c = await connect();
    try { await ensure(c); return await f(c); } finally { try { await c.end(); } catch {} }
  }
  const quota = async (c: SqlConn) => { const v = (await c.query(`SELECT v FROM cl_dl_settings WHERE k='default_quota'`)).rows[0]?.v; return v == null ? 5 : Math.max(0, Number(v) || 0); }; // 0 is a valid quota
  // Daily points (g per IST day, reset at midnight) + earned points (permanent). Total = earned + daily left; a download spends daily first.
  // Users that predate the model migrate lazily: under the old model the first g downloads came from the one-time quota and the rest from bonus,
  // so earned spent = clamp(used - g, 0, bonus). Nothing earned is lost; used-up one-time quota just becomes a fresh daily allowance.
  const calc = (u: any, p: any, g: number) => {
    const today = istDay(now());
    const bonus = Number(u.bonus);
    const spent = p ? Number(p.spent) : Math.min(bonus, Math.max(0, Number(u.used) - g));
    const dUsed = p && String(p.d_day) === today ? Number(p.d_used) : 0;
    const earned = Math.max(0, bonus - spent), daily = Math.max(0, g - dUsed);
    return { earned, daily, dailyMax: g, left: earned + daily };
  };
  const view = (u: any, g: number, p?: any) => ({ name: u.name, granted: g, used: Number(u.used), bonus: Number(u.bonus), blocked: Number(u.blocked) === 1,
    ...calc(u, p, g), created_ms: Number(u.created_ms), last_ms: Number(u.last_ms) });
  /** pts row for a user (created with the migrated 'spent'), rolled over to today. */
  const ptsRow = async (c: SqlConn, u: any, g: number) => {
    const today = istDay(now());
    const mig = Math.min(Number(u.bonus), Math.max(0, Number(u.used) - g));
    await c.query('INSERT INTO cl_pts(uid,spent,d_day,d_used) VALUES($1,$2,$3,0) ON CONFLICT (uid) DO NOTHING', [String(u.uid), mig, today]);
    await c.query('UPDATE cl_pts SET d_day=$2, d_used=0 WHERE uid=$1 AND d_day<>$3', [String(u.uid), today, today]);
    return (await c.query('SELECT * FROM cl_pts WHERE uid=$1', [String(u.uid)])).rows[0];
  };
  const earnCfg = async (c: SqlConn): Promise<EarnCfg> => {
    const o: any = { ...EARN_DEFAULTS };
    for (const r of (await c.query(`SELECT k,v FROM cl_dl_settings WHERE k LIKE 'earn_%'`)).rows) if (EARN_KEYS.includes(String(r.k)) && Number.isFinite(Number(r.v))) o[String(r.k)] = Math.max(0, Number(r.v));
    return o;
  };
  const earnRow = async (c: SqlConn, uid: string) => {
    await c.query('INSERT INTO cl_earn(uid,ref_code,day) VALUES($1,$2,$3) ON CONFLICT (uid) DO NOTHING', [uid, refCodeOf(uid), istDay(now())]);
    return (await c.query('SELECT * FROM cl_earn WHERE uid=$1', [uid])).rows[0];
  };
  const creditReferral = async (c: SqlConn, uid: string, ref: string) => {
    const ru = (await c.query('SELECT uid, refs FROM cl_earn WHERE ref_code=$1', [ref])).rows[0];
    if (!ru || String(ru.uid) === uid) return;
    const cfg = await earnCfg(c);
    if (cfg.earn_ref <= 0 || Number(ru.refs) >= cfg.earn_ref_max) return;
    // claim once per new account; pay only a real, unblocked referrer
    const mine = await c.query('UPDATE cl_earn SET ref_by=$2, ref_paid=1 WHERE uid=$1 AND ref_paid=0 AND ref_by IS NULL', [uid, String(ru.uid)]);
    if (!mine.rowCount) return;
    const amt = Math.floor(cfg.earn_ref);
    const pay = await c.query('UPDATE cl_users SET bonus=bonus+$2 WHERE uid=$1 AND blocked=0', [String(ru.uid), amt]);
    if (pay.rowCount) { await c.query('UPDATE cl_earn SET refs=refs+1, earned_total=earned_total+$2 WHERE uid=$1', [String(ru.uid), amt]); poke(String(ru.uid)); }
  };
  return {
    setUserHook(f: ((uid: string) => void) | null) { userHook = f; },
    /** Compact points view for many users in ONE query (live updates). Unregistered uids are left out. */
    async meBatch(uids: string[]) {
      const list = [...new Set(uids)].filter((u) => UID_RE.test(u)).slice(0, 500);
      if (!list.length) return {} as Record<string, any>;
      return withConn(async (c) => {
        const g = await quota(c), cfg = await earnCfg(c), today = istDay(now());
        const rows = (await c.query(`SELECT u.*, p.spent, p.d_day, p.d_used, p.w_day, p.w_s, e.watch_s FROM cl_users u LEFT JOIN cl_pts p ON p.uid=u.uid LEFT JOIN cl_earn e ON e.uid=u.uid WHERE u.uid IN (${list.map((_, i) => '$' + (i + 1)).join(',')})`, list)).rows;
        const out: Record<string, any> = {};
        for (const r of rows) {
          const v = view(r, g, r.d_day == null ? null : r);
          out[String(r.uid)] = { name: v.name, left: v.left, earned: v.earned, daily: v.daily, dailyMax: v.dailyMax, watchTodayS: r.w_day != null && String(r.w_day) === today ? Number(r.w_s) : 0, watchPendingS: Number(r.watch_s || 0), watchUnitS: Math.max(60, Math.round(3600 / Math.max(0.0001, cfg.earn_watch_per_hr || 1))) };
        }
        return out;
      });
    },
    async me(uid: string) {
      return withConn(async (c) => {
        const u = (await c.query('SELECT * FROM cl_users WHERE uid=$1', [uid])).rows[0];
        if (!u) return { registered: false };
        const e = await earnRow(c, uid);
        const g = await quota(c), p = await ptsRow(c, u, g), cfg = await earnCfg(c);
        const today = istDay(now());
        return { registered: true, ...view(u, g, p), watchTodayS: String(p?.w_day) === today ? Number(p.w_s) : 0, watchPendingS: Number(e?.watch_s || 0), watchUnitS: Math.max(60, Math.round(3600 / Math.max(0.0001, cfg.earn_watch_per_hr || 1))), refCode: String(e?.ref_code || ''), refs: Number(e?.refs || 0), earnedToday: Number(e?.earned_day || 0), earn: await earnCfg(c) };
      });
    },
    async register(uid: string, name: string, ref?: string) {
      return withConn(async (c) => {
        const t = now();
        const existed = !!(await c.query('SELECT 1 x FROM cl_users WHERE uid=$1', [uid])).rows[0];
        try {
          await c.query('INSERT INTO cl_users(uid,name,name_lc,created_ms,last_ms) VALUES($1,$2,$3,$4,$5)', [uid, name, name.toLowerCase(), t, t]);
        } catch (e: any) {
          const dupe = (await c.query('SELECT uid FROM cl_users WHERE name_lc=$1', [name.toLowerCase()])).rows[0];
          if (dupe && String(dupe.uid) !== uid) return { ok: false, error: 'name_taken' };
          const mine = (await c.query('SELECT uid FROM cl_users WHERE uid=$1', [uid])).rows[0];
          if (!mine) throw e; // a real DB failure, not a duplicate: surface it
        }
        const u = (await c.query('SELECT * FROM cl_users WHERE uid=$1', [uid])).rows[0];
        await earnRow(c, uid);
        if (!existed && ref && /^[A-Za-z0-9]{6,16}$/.test(ref)) { try { await creditReferral(c, uid, ref); } catch (e: any) { console.warn('[dl] referral failed:', String(e?.message || e).slice(0, 160)); } }
        const g = await quota(c);
        poke(uid);
        return { ok: true, ...view(u, g, await ptsRow(c, u, g)) };
      });
    },
    /** Watch seconds (already wall-clock capped by the heartbeat) -> credits. Registered users only. */
    async earnWatch(uid: string, sec: number) {
      const s = Math.max(0, Math.min(3600, Math.floor(sec) || 0));
      if (!s) return { credited: 0 };
      return withConn(async (c) => {
        if (!(await c.query('SELECT 1 x FROM cl_users WHERE uid=$1 AND blocked=0', [uid])).rows[0]) return { credited: 0 };
        const cfg = await earnCfg(c);
        { // today's stream time (shown in the points panel), independent of the credit cap
          const u0 = (await c.query('SELECT * FROM cl_users WHERE uid=$1', [uid])).rows[0]; const g0 = await quota(c); await ptsRow(c, u0, g0);
          const d0 = istDay(now());
          await c.query('UPDATE cl_pts SET w_day=$2, w_s=0 WHERE uid=$1 AND w_day<>$3', [uid, d0, d0]);
          await c.query('UPDATE cl_pts SET w_s=w_s+$2 WHERE uid=$1', [uid, s]);
          poke(uid);
        }
        if (cfg.earn_watch_per_hr <= 0 || cfg.earn_watch_max_day <= 0) return { credited: 0 };
        const T = Math.max(60, Math.round(3600 / cfg.earn_watch_per_hr)); // seconds of watching per credit
        await earnRow(c, uid);
        const d = istDay(now());
        await c.query('UPDATE cl_earn SET day=$2, earned_day=0 WHERE uid=$1 AND day<>$3', [uid, d, d]);
        await c.query('UPDATE cl_earn SET watch_s=watch_s+$2 WHERE uid=$1', [uid, s]);
        const e = (await c.query('SELECT watch_s, earned_day FROM cl_earn WHERE uid=$1', [uid])).rows[0];
        const room = cfg.earn_watch_max_day - Number(e.earned_day);
        const n = Math.min(Math.floor(Number(e.watch_s) / T), room);
        if (room <= 0) { await c.query('UPDATE cl_earn SET watch_s=$2 WHERE uid=$1 AND watch_s>$3', [uid, T - 1, T - 1]); return { credited: 0 }; } // capped today: do not bank more than one unit
        if (n < 1) return { credited: 0 };
        const r = await c.query('UPDATE cl_earn SET watch_s=watch_s+$2, earned_day=earned_day+$3, earned_total=earned_total+$4 WHERE uid=$1 AND watch_s>=$5 AND earned_day+$6<=$7', [uid, -n * T, n, n, n * T, n, cfg.earn_watch_max_day]);
        if (!r.rowCount) return { credited: 0 };
        await c.query('UPDATE cl_users SET bonus=bonus+$2 WHERE uid=$1', [uid, n]);
        poke(uid);
        return { credited: n };
      });
    },
    /** Atomic: a point is taken only when one is left. Daily points go first, then earned. Returns which one (src) so a refund goes back to the same pot. */
    async grant(uid: string, media: string) {
      return withConn(async (c) => {
        const t = now();
        const u = (await c.query('SELECT * FROM cl_users WHERE uid=$1', [uid])).rows[0];
        if (!u) return { ok: false, error: 'need_register' };
        if (Number(u.blocked) === 1) return { ok: false, error: 'blocked' };
        const g = await quota(c);
        await ptsRow(c, u, g);
        const today = istDay(t);
        let src = '';
        const d = await c.query('UPDATE cl_pts SET d_used=d_used+1 WHERE uid=$1 AND d_day=$2 AND d_used < $3 RETURNING d_used', [uid, today, g]);
        if (d.rows.length) src = 'd';
        else {
          const e = await c.query('UPDATE cl_pts SET spent=spent+1 WHERE uid=$1 AND spent < (SELECT bonus FROM cl_users WHERE uid=$2) RETURNING spent', [uid, uid]);
          if (e.rows.length) src = 'e';
        }
        if (!src) return { ok: false, error: 'no_credits', left: 0 };
        await c.query('UPDATE cl_users SET used=used+1, last_ms=$2 WHERE uid=$1', [uid, t]);
        await c.query('INSERT INTO cl_dl_ledger(uid,at_ms,media) VALUES($1,$2,$3)', [uid, t, media]);
        await c.query('DELETE FROM cl_dl_ledger WHERE at_ms < $1', [t - LEDGER_KEEP_MS]);
        const u2 = (await c.query('SELECT * FROM cl_users WHERE uid=$1', [uid])).rows[0];
        const v = view(u2, g, (await c.query('SELECT * FROM cl_pts WHERE uid=$1', [uid])).rows[0]);
        poke(uid);
        return { ok: true, src, left: v.left, earned: v.earned, daily: v.daily };
      });
    },
    /** Give one point back (download failed before any bytes went out), to the pot it came from. A daily point is only restored on the same IST day. */
    async refund(uid: string, media: string, src?: string) {
      return withConn(async (c) => {
        const today = istDay(now());
        let done = false;
        if (src !== 'e') done = Boolean((await c.query('UPDATE cl_pts SET d_used=d_used-1 WHERE uid=$1 AND d_day=$2 AND d_used>0', [uid, today])).rowCount);
        if (!done && src !== 'd') done = Boolean((await c.query('UPDATE cl_pts SET spent=spent-1 WHERE uid=$1 AND spent>0', [uid])).rowCount);
        await c.query('UPDATE cl_users SET used=used-1 WHERE uid=$1 AND used>0', [uid]);
        await c.query('DELETE FROM cl_dl_ledger WHERE uid=$1 AND media=$2 AND at_ms=(SELECT max(at_ms) FROM cl_dl_ledger WHERE uid=$3 AND media=$4)', [uid, media, uid, media]);
        poke(uid);
      });
    },
    async overview() {
      return withConn(async (c) => {
        const g = await quota(c);
        const users = (await c.query('SELECT u.*, p.spent, p.d_day, p.d_used FROM cl_users u LEFT JOIN cl_pts p ON p.uid=u.uid ORDER BY u.last_ms DESC LIMIT 500')).rows.map((u: any) => view(u, g, u.d_day == null ? null : u));
        return { defaultQuota: g, earn: await earnCfg(c), totalDownloads: Number((await c.query('SELECT count(*) c FROM cl_dl_ledger')).rows[0]?.c || 0), users };
      });
    },
    /** generic numeric settings (egress target, per-node monthly caps): keys 'cap:<nodeId>' and 'egress_target_gb' only */
    async getAll() { return withConn(async (c) => { const o: Record<string, number> = {}; for (const r of (await c.query(`SELECT k,v FROM cl_dl_settings WHERE k LIKE 'cap:%' OR k='egress_target_gb'`)).rows) o[String(r.k)] = Number(r.v); return o; }); },
    async setNum(k: string, v: number | null) {
      if (!/^(cap:[A-Za-z0-9._:\/@-]{1,120}|egress_target_gb)$/.test(k)) return;
      await withConn(async (c) => {
        if (v == null) await c.query('DELETE FROM cl_dl_settings WHERE k=$1', [k]);
        else await c.query(`INSERT INTO cl_dl_settings(k,v) VALUES($1,$2) ON CONFLICT (k) DO UPDATE SET v=excluded.v`, [k, String(Math.max(0, Math.min(1e6, v)))]);
      });
    },
    async setEarn(o: Record<string, any>) {
      await withConn(async (c) => { for (const k of EARN_KEYS) if (o[k] !== undefined && Number.isFinite(Number(o[k]))) await c.query(`INSERT INTO cl_dl_settings(k,v) VALUES($1,$2) ON CONFLICT (k) DO UPDATE SET v=excluded.v`, [k, String(Math.max(0, Math.min(1000, Math.floor(Number(o[k])))))]); });
    },
    async getEarn() { return withConn((c) => earnCfg(c)); },
    async setQuota(n: number) { await withConn(async (c) => { await c.query(`INSERT INTO cl_dl_settings(k,v) VALUES('default_quota',$1) ON CONFLICT (k) DO UPDATE SET v=excluded.v`, [String(Math.max(0, Math.floor(n)))]); }); },
    async bonusAll(amount: number) {
      const n = Math.max(1, Math.min(100, Math.floor(amount) || 0));
      return withConn(async (c) => {
        await c.query('UPDATE cl_users SET bonus=bonus+$1 WHERE blocked=0', [n]);
        const users = Number((await c.query('SELECT count(*) c FROM cl_users WHERE blocked=0')).rows[0]?.c || 0);
        return { users, points: n };
      });
    },
    async userAction(name: string, action: string, amount: number) {
      return withConn(async (c) => {
        const lc = name.toLowerCase();
        if (action === 'bonus') await c.query('UPDATE cl_users SET bonus=bonus+$2 WHERE name_lc=$1', [lc, Math.max(0, Math.floor(amount) || 0)]);
        else if (action === 'block') await c.query('UPDATE cl_users SET blocked=1 WHERE name_lc=$1', [lc]);
        else if (action === 'unblock') await c.query('UPDATE cl_users SET blocked=0 WHERE name_lc=$1', [lc]);
        else if (action === 'reset') { await c.query('UPDATE cl_users SET used=0 WHERE name_lc=$1', [lc]); await c.query('UPDATE cl_pts SET d_used=0, spent=0 WHERE uid=(SELECT uid FROM cl_users WHERE name_lc=$1)', [lc]); }
        const u = (await c.query('SELECT * FROM cl_users WHERE name_lc=$1', [lc])).rows[0];
        if (!u) return { ok: false, error: 'not_found' };
        poke(String(u.uid));
        const g = await quota(c);
        return { ok: true, ...view(u, g, await ptsRow(c, u, g)) };
      });
    },
  };
}

export function ppdlInit(d: DlDeps) {
  const now = d.now || Date.now;
  const store = createDlStore(d.connect, now);
  const json = (res: any, code: number, body: any) => { res.setHeader('Cache-Control', 'no-store'); res.status(code).json(body); };
  const safeName = (s: any) => { const v = String(s || '').replace(/\s+/g, ' ').trim(); return NAME_RE.test(v) ? v : ''; };

  d.app.post('/api/dl/register', async (req: any, res: any) => {
    const uid = String(req.body?.u || '');
    const name = safeName(req.body?.name);
    if (!UID_RE.test(uid)) return json(res, 400, { ok: false, error: 'bad_uid' });
    if (!name) return json(res, 400, { ok: false, error: 'bad_name' });
    try { json(res, 200, await store.register(uid, name, String(req.body?.ref || ''))); } catch (e: any) { console.warn('[dl] register failed:', String(e?.message || e).slice(0, 200)); json(res, 500, { ok: false, error: 'server' }); }
  });
  d.app.get('/api/dl/me', async (req: any, res: any) => {
    const uid = String(req.query.u || '');
    if (!UID_RE.test(uid)) return json(res, 400, { ok: false, error: 'bad_uid' });
    try { json(res, 200, { ok: true, ...(await store.me(uid)) }); } catch (e) { json(res, 500, { ok: false, error: 'server' }); }
  });
  d.app.post('/api/dl/grant', async (req: any, res: any) => {
    if (!d.shieldOk(req)) return json(res, 403, { ok: false, error: 'forbidden' });
    const uid = String(req.body?.u || '');
    const media = String(req.body?.mediaId || '');
    if (!UID_RE.test(uid) || !media || !d.mediaExists(media)) return json(res, 400, { ok: false, error: 'bad_request' });
    try {
      const r = await store.grant(uid, media);
      if (!r.ok) return json(res, 403, r);
      json(res, 200, { ok: true, url: d.issueDownloadUrl(media, uid), left: r.left });
    } catch (e) { json(res, 500, { ok: false, error: 'server' }); }
  });

  // ---- admin (Downloads tab) ----
  d.app.get('/api/admin/dl/overview', async (req: any, res: any) => {
    if (!d.requireAdmin(req, res)) return;
    try { json(res, 200, { ok: true, ...(await store.overview()) }); } catch (e) { json(res, 500, { ok: false, error: 'server' }); }
  });
  d.app.post('/api/admin/dl/config', async (req: any, res: any) => {
    if (!d.requireAdmin(req, res)) return;
    const hasQ = req.body?.defaultQuota !== undefined;
    const n = Number(req.body?.defaultQuota);
    if (hasQ && (!Number.isFinite(n) || n < 0 || n > 10000)) return json(res, 400, { ok: false, error: 'bad_quota' });
    try { if (hasQ) await store.setQuota(n); await store.setEarn(req.body || {}); json(res, 200, { ok: true, defaultQuota: hasQ ? Math.floor(n) : undefined, earn: await store.getEarn() }); } catch (e) { json(res, 500, { ok: false, error: 'server' }); }
  });
  d.app.post('/api/admin/dl/user', async (req: any, res: any) => {
    if (!d.requireAdmin(req, res)) return;
    const name = safeName(req.body?.name);
    const action = String(req.body?.action || '');
    if (!name || !['bonus', 'block', 'unblock', 'reset'].includes(action)) return json(res, 400, { ok: false, error: 'bad_request' });
    try { json(res, 200, await store.userAction(name, action, Number(req.body?.amount) || 0)); } catch (e) { json(res, 500, { ok: false, error: 'server' }); }
  });
  d.app.post('/api/admin/egress/cap', async (req: any, res: any) => {
    if (!d.requireAdmin(req, res)) return;
    const id = String(req.body?.id || ''); const gb = req.body?.gb;
    try {
      if (id === 'target') await store.setNum('egress_target_gb', Number(gb) > 0 ? Number(gb) : null);
      else await store.setNum('cap:' + id, gb === null || gb === '' || !(Number(gb) > 0) ? null : Number(gb));
      json(res, 200, { ok: true });
    } catch (e) { json(res, 500, { ok: false, error: 'server' }); }
  });
  return store;
}
