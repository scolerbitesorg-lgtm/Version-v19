// Multi-node support (Dec 2026). Several identical nodes share ONE external Postgres (DATABASE_URL, e.g. Neon,
// Reverhost, Enzonic: any Postgres works). Every node keeps its own local SQLite for fast reads; Postgres only holds
//   cl_lease    : who is the leader (only the leader runs Telegram polling, userbot, ingest jobs)
//   cl_nodes    : node registry + health for the router
//   cl_snapshot : the latest catalog snapshot (gzip, base64) written by the leader, pulled by replicas
// The DB is touched only in a "sync slot" every CLUSTER_SYNC_MIN minutes (default 2), aligned to the wall clock so
// all nodes hit it in the same window. That lets a scale-to-zero DB (Neon) sleep between slots.
import zlib from 'node:zlib';
import crypto from 'node:crypto';

export interface SqlConn { query(text: string, params?: any[]): Promise<{ rows: any[]; rowCount?: number | null }>; end(): Promise<void>; }

export interface SnapshotPort {
  /** counter that changes on every catalog change (leader side) */
  version(): number;
  /** gzip+base64 snapshot of the local data (leader side) */
  dump(): string;
  /** replace local data with a snapshot (replica side); meta identifies the applied snapshot so lineage survives restarts */
  apply(blob: string, meta?: { key: string; atMs: number }): void;
  /** wall-clock ms of the newest content the local db holds (local mutation OR applied snapshot), persisted across
   *  restarts; 0 = no lineage information. When provided, a stale snapshot is NEVER applied over fresher local
   *  data: the node pushes its local state instead (no-wipe guard). */
  freshMs?: () => number;
  /** the `${node}:${ver}:${at_ms}` key of the last applied/pushed snapshot, persisted across restarts ('' = none) */
  appliedKey?: () => string;
  /** true when the local db holds real content (not just seed/schema). A wiped node returns false and recovers by pulling. */
  hasData?: () => boolean;
  /** persist any pending freshness marker (called on clean stop) */
  flush?: () => void;
}

export interface ClusterOpts {
  connect: () => Promise<SqlConn>;
  nodeId: string;
  publicUrl: string;
  role: 'auto' | 'leader' | 'replica';
  syncMs: number;
  snapshot: SnapshotPort;
  health: () => Record<string, any>;
  onLeader: (isLeader: boolean) => void;
  now?: () => number;
  log?: (...a: any[]) => void;
}

const SCHEMA = [
  `CREATE TABLE IF NOT EXISTS cl_lease(id INTEGER PRIMARY KEY, holder TEXT NOT NULL, until_ms BIGINT NOT NULL, epoch BIGINT NOT NULL)`,
  `CREATE TABLE IF NOT EXISTS cl_nodes(id TEXT PRIMARY KEY, url TEXT NOT NULL, role TEXT NOT NULL, leader INTEGER NOT NULL, seen_ms BIGINT NOT NULL, info TEXT)`,
  `CREATE TABLE IF NOT EXISTS cl_snapshot(id INTEGER PRIMARY KEY, ver BIGINT NOT NULL, at_ms BIGINT NOT NULL, node TEXT NOT NULL, bytes INTEGER NOT NULL, data TEXT NOT NULL)`,
  // Push history: cl_snapshot holds only the LATEST snapshot. If a bad push ever lands, the catalog copy is gone
  // with it. Keep the last few pushed snapshots so a wiped/broken cluster can be rolled back by hand (SQL).
  `CREATE TABLE IF NOT EXISTS cl_snapshots(ver BIGINT PRIMARY KEY, at_ms BIGINT NOT NULL, node TEXT NOT NULL, bytes INTEGER NOT NULL, data TEXT NOT NULL)`,
];
const HISTORY_KEEP = 10; // newest pushed snapshots retained in cl_snapshots

export function createCluster(o: ClusterOpts) {
  const now = o.now || Date.now;
  const log = o.log || ((...a: any[]) => console.log('[cluster]', ...a));
  const ttl = Math.round(o.syncMs * 2.5);
  let leader = false;
  let timer: NodeJS.Timeout | null = null;
  let stopped = false;
  let appliedVer = 0;
  let appliedKey = ''; // `${node}:${ver}:${at_ms}` of the snapshot our local data currently matches
  let pushedLocalVer = -1;
  let pushedVer = 0;
  let lastPushMs = 0; // freshMs() captured at our last successful push (mutations during the push stay dirty)
  let peers: { id: string; url: string; role: string; leader: boolean; seen: number; info: any }[] = [];
  let leaderInfo = { id: '', url: '' };
  const st = { ticks: 0, lastOkAt: 0, lastErr: '', lastErrAt: 0, pushes: 0, pulls: 0, takeovers: 0, lastSnapshotBytes: 0, dbMsLast: 0 };

  let schemaOk = false;
  async function ensureSchema(c: SqlConn) {
    if (schemaOk) return;
    let have = true;
    try { await c.query('SELECT 1 FROM cl_lease LIMIT 1'); await c.query('SELECT 1 FROM cl_nodes LIMIT 1'); await c.query('SELECT 1 FROM cl_snapshot LIMIT 1'); await c.query('SELECT 1 FROM cl_snapshots LIMIT 1'); } catch { have = false; }
    if (!have) for (const s of SCHEMA) await c.query(s);
    await c.query(`INSERT INTO cl_lease(id,holder,until_ms,epoch) VALUES(1,'',0,0) ON CONFLICT (id) DO NOTHING`);
    schemaOk = true;
  }

  function setLeader(v: boolean) {
    if (v === leader) return;
    leader = v;
    log(v ? 'this node is now LEADER' : 'this node is now a replica');
    try { o.onLeader(v); } catch (e) { log('onLeader failed', e); }
  }

  const freshMs = () => Math.max(0, Number(o.snapshot.freshMs?.() || 0));
  appliedKey = String(o.snapshot.appliedKey?.() || ''); // lineage persisted by the port survives our restart

  async function pullRow(c: SqlConn, row: any) {
    if (row.data === undefined) { // the per-tick check reads metadata only; the blob is fetched just when we really pull
      const d = await c.query('SELECT data FROM cl_snapshot WHERE id=1 AND ver=$1', [row.ver]);
      if (!d.rows.length) return false; // a newer snapshot landed meanwhile; the next slot pulls it
      row = { ...row, data: d.rows[0].data };
    }
    const key = `${row.node}:${row.ver}:${row.at_ms}`;
    o.snapshot.apply(String(row.data), { key, atMs: Number(row.at_ms) });
    appliedVer = Number(row.ver);
    appliedKey = key;
    st.pulls++;
    return true;
  }

  async function push(c: SqlConn) {
    const fm = freshMs();
    const lv = o.snapshot.version();
    const blob = o.snapshot.dump();
    const ver = Math.max(now(), pushedVer + 1);
    const at = now();
    await c.query(
      `INSERT INTO cl_snapshot(id,ver,at_ms,node,bytes,data) VALUES(1,$1,$2,$3,$4,$5)
       ON CONFLICT (id) DO UPDATE SET ver=excluded.ver, at_ms=excluded.at_ms, node=excluded.node, bytes=excluded.bytes, data=excluded.data`,
      [ver, at, o.nodeId, blob.length, blob]);
    pushedLocalVer = lv; pushedVer = ver; appliedVer = ver;
    appliedKey = `${o.nodeId}:${ver}:${at}`;
    lastPushMs = Math.max(lastPushMs, fm);
    st.pushes++; st.lastSnapshotBytes = blob.length;
    try {
      await c.query(`INSERT INTO cl_snapshots(ver,at_ms,node,bytes,data) VALUES($1,$2,$3,$4,$5) ON CONFLICT (ver) DO NOTHING`, [ver, at, o.nodeId, blob.length, blob]);
      await c.query(`DELETE FROM cl_snapshots WHERE ver NOT IN (SELECT ver FROM cl_snapshots ORDER BY ver DESC LIMIT ${HISTORY_KEEP})`);
    } catch (e) { log('snapshot history write failed (push itself is safe):', e); } // history must never break a push
  }

  /** One DB session: heartbeat, lease, snapshot sync, peer list. Safe to call any time. */
  async function tick() {
    if (stopped) return;
    st.ticks++;
    const t0 = Date.now();
    let c: SqlConn | null = null;
    try {
      c = await o.connect();
      await ensureSchema(c);
      const t = now();
      let wasLeader = leader;
      if (o.role !== 'replica') {
        const got = await c.query(
          `UPDATE cl_lease SET holder=$1, until_ms=$2, epoch=CASE WHEN holder=$1 THEN epoch ELSE epoch+1 END WHERE id=1 AND (holder=$1 OR until_ms<$3) RETURNING epoch`,
          [o.nodeId, t + ttl, t]);
        let isL = (got.rows?.length || 0) > 0;
        // Lease guard: a node that reports leaseGuard (hub-v5+) takes the lease from a holder that does not report it
        // (an old build that cannot serve newer admin routes). Compare-and-set on the observed holder, so two
        // guard nodes never fight and a guard holder is never displaced by this rule.
        if (!isL) {
          try {
            let mineGuard = false; try { mineGuard = !!o.health()?.leaseGuard; } catch {}
            if (mineGuard) {
              const h = (await c.query('SELECT l.holder AS holder, n.info AS info FROM cl_lease l LEFT JOIN cl_nodes n ON n.id = l.holder WHERE l.id=1')).rows[0];
              if (h && String(h.holder) && String(h.holder) !== o.nodeId && !safeJson(h.info)?.leaseGuard) {
                const st2 = await c.query('UPDATE cl_lease SET holder=$1, until_ms=$2, epoch=epoch+1 WHERE id=1 AND holder=$3 RETURNING epoch', [o.nodeId, t + ttl, String(h.holder)]);
                if ((st2.rows?.length || 0) > 0) { isL = true; log(`lease guard: took the lease from old-build holder ${String(h.holder).slice(0, 40)}`); }
              }
            }
          } catch (e) { log('lease guard check failed', e); }
        }
        if (isL && !wasLeader) {
          st.takeovers++;
          // Legacy ports (no freshMs) cannot prove local freshness: take over with the newest snapshot, as before.
          // Ports with freshMs skip this: the freshness check below decides push-vs-pull and a stale snapshot can
          // never wipe fresher local data.
          if (!o.snapshot.freshMs) {
            try { const r = await c.query('SELECT ver,at_ms,node,data FROM cl_snapshot WHERE id=1'); if (r.rows.length) await pullRow(c, r.rows[0]); } catch (e) { log('takeover pull failed', e); }
            pushedLocalVer = o.snapshot.version();
          }
        }
        if (!isL) setLeader(false);
        else setLeader(true);
      } else setLeader(false);
      // Snapshot sync, one rule set for leader and replica:
      //   no snapshot yet                     -> a leader WITH content publishes its local state
      //   local fresher than remote           -> never pull over it; the leader pushes its local state instead
      //   remote matches our applied lineage  -> in sync, nothing to do
      //   local db empty (wiped/new)          -> pull to recover
      //   local has content but NO lineage    -> the leader publishes it (replicas then recover from it); a replica pulls
      //   remote newer than anything we hold  -> pull
      const sr = await c.query('SELECT ver,at_ms,node FROM cl_snapshot WHERE id=1');
      const row = sr.rows[0] || null;
      const hasFresh = !!o.snapshot.freshMs;
      const hd = o.snapshot.hasData ? o.snapshot.hasData() : true;
      if (!row) {
        if (leader && (hd || !hasFresh)) await push(c);
      } else {
        const fm = freshMs();
        const key = `${row.node}:${row.ver}:${row.at_ms}`;
        if (hasFresh && fm > Number(row.at_ms) && fm > lastPushMs) {
          if (leader) { log(`local sqlite newer than cluster snapshot (local ${fm} > snapshot ${row.at_ms}); pushing local state instead of pulling`); await push(c); }
          else log(`local sqlite newer than cluster snapshot (local ${fm} > snapshot ${row.at_ms}); keeping local state (not leader)`);
        } else if (!hasFresh && leader && o.snapshot.version() !== pushedLocalVer) {
          await push(c);
        } else if (key === appliedKey) {
          // in sync
        } else if (hasFresh && !hd) {
          await pullRow(c, row); // wiped/fresh node: recover from the snapshot
        } else if (hasFresh && fm === 0) {
          if (leader) { log(`local db has content but no recorded lineage; publishing local state over snapshot ${row.at_ms} instead of pulling`); await push(c); }
          else await pullRow(c, row);
        } else {
          await pullRow(c, row); // remote is newer than everything we hold: adopt it
        }
      }
      await c.query(
        `INSERT INTO cl_nodes(id,url,role,leader,seen_ms,info) VALUES($1,$2,$3,$4,$5,$6)
         ON CONFLICT (id) DO UPDATE SET url=excluded.url, role=excluded.role, leader=excluded.leader, seen_ms=excluded.seen_ms, info=excluded.info`,
        [o.nodeId, o.publicUrl, o.role, leader ? 1 : 0, t, JSON.stringify(o.health())]);
      const ns = await c.query('SELECT id,url,role,leader,seen_ms,info FROM cl_nodes');
      peers = ns.rows.map((r: any) => ({ id: String(r.id), url: String(r.url), role: String(r.role), leader: Number(r.leader) === 1, seen: Number(r.seen_ms), info: safeJson(r.info) }));
      const L = await c.query('SELECT holder FROM cl_lease WHERE id=1');
      const lid = String(L.rows[0]?.holder || '');
      const lp = peers.find((p) => p.id === lid);
      leaderInfo = { id: lid, url: lp?.url || '' };
      st.lastOkAt = now(); st.lastErr = '';
    } catch (e: any) {
      st.lastErr = String(e?.message || e).slice(0, 200); st.lastErrAt = now();
      log('sync failed:', st.lastErr);
      // A leader that cannot reach the DB past its lease must stop doing jobs (another node may take over).
      if (leader && now() - st.lastOkAt > ttl) setLeader(false);
    } finally {
      st.dbMsLast = Date.now() - t0;
      try { await c?.end(); } catch { /* ignore */ }
    }
  }

  function jitterMs() {
    const h = crypto.createHash('sha1').update(o.nodeId).digest().readUInt16BE(0);
    return h % Math.max(1000, Math.min(30_000, Math.floor(o.syncMs / 10)));
  }
  let dirtyTimer: any = null;
  let failStreak = 0;
  function nextDelay() {
    const t = now();
    if (st.lastErr) { failStreak++; return Math.min(o.syncMs, 30_000 * failStreak); } // retry soon after a failed session
    failStreak = 0;
    const slot = Math.floor(t / o.syncMs) * o.syncMs + o.syncMs;
    return Math.max(1000, slot + jitterMs() - t);
  }
  function loop() {
    if (stopped) return;
    timer = setTimeout(async () => { await tick(); loop(); }, nextDelay());
    timer.unref?.();
  }

  return {
    async start() {
      await tick(); loop();
      // Faster than the sync slot: a leader with unpushed local changes pushes within ~15 s, so a crash right
      // after a change cannot strand data that only exists locally.
      dirtyTimer = setInterval(() => { if (leader && freshMs() > lastPushMs) void tick(); }, 15_000);
      dirtyTimer.unref?.();
    },
    tick,
    async stop() {
      stopped = true; if (timer) clearTimeout(timer); if (dirtyTimer) clearInterval(dirtyTimer);
      try { o.snapshot.flush?.(); } catch { /* ignore */ }
      if (leader) { // hand the lease over immediately on a clean shutdown
        try { const c = await o.connect(); await c.query(`UPDATE cl_lease SET until_ms=0 WHERE id=1 AND holder=$1`, [o.nodeId]); await c.end(); } catch { /* ignore */ }
      }
      leader = false;
    },
    isLeader: () => leader,
    leaderUrl: () => leaderInfo.url,
    /** healthy = heartbeat within 2.5 sync slots */
    nodes() {
      const t = now();
      return peers.map((p) => ({ id: p.id, url: p.url, role: p.role, leader: p.leader, healthy: t - p.seen <= ttl, ageS: Math.round((t - p.seen) / 1000), info: p.info }));
    },
    status() { return { nodeId: o.nodeId, role: o.role, leader, leaderUrl: leaderInfo.url, syncMin: Math.round(o.syncMs / 6000) / 10, leaseTtlMin: Math.round(ttl / 6000) / 10, ...st, appliedVer, lastPushMs }; },
  };
}

function safeJson(s: any) { try { return s ? JSON.parse(String(s)) : null; } catch { return null; } }

/** Live health probe of one peer's /api/cluster/self. Carries the gate header when the cluster is behind
 *  GATE_SECRET, otherwise every probe is rejected at the peer's gate and the node looks down while it is up. */
export async function probeNode(url: string, timeoutMs: number, gate?: string, peer?: string): Promise<{ ok: boolean; info?: any; err?: string }> {
  try {
    const ac = new AbortController(); const tm = setTimeout(() => ac.abort(), timeoutMs);
    const headers: Record<string, string> = {};
    if (gate) headers['x-rb-gate'] = gate;
    if (peer) headers['x-rb-peer'] = peer;
    const r = await fetch(String(url).replace(/\/+$/, '') + '/api/cluster/self', { signal: ac.signal, headers }); clearTimeout(tm);
    if (r.ok) return { ok: true, info: await r.json() };
    return { ok: false, err: 'HTTP ' + r.status };
  } catch (e: any) {
    return { ok: false, err: String(e?.name === 'AbortError' ? 'timeout' : e?.message || e).slice(0, 80) };
  }
}

// ---- snapshot helpers over a node:sqlite database ----
const SKIP = new Set(['audit', 'reader_bot_events', 'reader_replay']);
type Row = Record<string, any>;
export function listSnapshotTables(db: any): string[] {
  return (db.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE 'items_fts%' ORDER BY name").all() as Row[])
    .map((r) => String(r.name)).filter((n) => !SKIP.has(n) && !n.startsWith('_') && /^[A-Za-z0-9_]+$/.test(n)); // _-prefixed tables (e.g. _sync_meta) are per-node state, never snapshotted
}
const enc = (v: any) => (v instanceof Uint8Array ? { $b: Buffer.from(v).toString('base64') } : v);
const dec = (v: any) => (v && typeof v === 'object' && '$b' in v ? Buffer.from(v.$b, 'base64') : v);

export function dumpDb(db: any): string {
  // One read transaction: without it each table is read at a different moment while the leader keeps writing,
  // which produces torn snapshots (a batch marked live while its items are missing, or vice versa).
  db.exec('BEGIN');
  try {
    const out: Record<string, { cols: string[]; rows: any[][] }> = {};
    for (const t of listSnapshotTables(db)) {
      const rows = db.prepare(`SELECT * FROM "${t}"`).all() as Row[];
      const cols = rows.length ? Object.keys(rows[0]) : (db.prepare(`PRAGMA table_info("${t}")`).all() as Row[]).map((r) => String(r.name));
      out[t] = { cols, rows: rows.map((r) => cols.map((c) => enc(r[c]))) };
    }
    return zlib.gzipSync(Buffer.from(JSON.stringify({ v: 1, tables: out }))).toString('base64');
  } finally { db.exec('COMMIT'); }
}

export function applyDb(db: any, blob: string): { tables: number; rows: number } {
  const snap = JSON.parse(zlib.gunzipSync(Buffer.from(blob, 'base64')).toString('utf8'));
  const local = new Set(listSnapshotTables(db));
  let nt = 0, nr = 0;
  db.exec('BEGIN IMMEDIATE');
  try {
    for (const [t, d] of Object.entries<any>(snap.tables || {})) {
      if (!local.has(t)) continue;
      const have = new Set((db.prepare(`PRAGMA table_info("${t}")`).all() as Row[]).map((r) => String(r.name)));
      const idx = d.cols.map((c: string, i: number) => [c, i] as [string, number]).filter(([c]: [string, number]) => have.has(c) && /^[A-Za-z0-9_]+$/.test(c));
      db.exec(`DELETE FROM "${t}"`);
      if (!idx.length) continue;
      const ins = db.prepare(`INSERT OR REPLACE INTO "${t}"(${idx.map(([c]: [string, number]) => `"${c}"`).join(',')}) VALUES(${idx.map(() => '?').join(',')})`);
      for (const r of d.rows) { ins.run(...idx.map(([, i]: [string, number]) => dec(r[i]))); nr++; }
      nt++;
    }
    db.exec('COMMIT');
  } catch (e) { try { db.exec('ROLLBACK'); } catch { /* ignore */ } throw e; }
  return { tables: nt, rows: nr };
}

/** pg connection factory for DATABASE_URL (short-lived connection per sync slot, so an idle DB can sleep) */
export function pgConnector(url: string): () => Promise<SqlConn> {
  return async () => {
    const mod: any = await import('pg');
    const Client = (mod.default || mod).Client;
    const c = new Client({ connectionString: url, connectionTimeoutMillis: 30_000, query_timeout: 60_000 });
    c.on('error', () => { /* connection dropped; the tick reports it */ });
    await c.connect();
    return c as SqlConn;
  };
}
