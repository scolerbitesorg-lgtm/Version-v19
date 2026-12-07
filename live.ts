// Live updates without extra infrastructure. One tiny stream per open page (Server-Sent Events) plus a polling fallback.
// What goes over it is small: a "catalog changed" nudge (clients refetch what they show) and the signed-in user's points view.
// Cluster: catalog nudges fire when THIS node's catalog changes (a leader write, or a replica applying the leader's snapshot).
// Points live in the shared Postgres and can change on any node (or the standalone bot), so while at least one client is
// connected the node runs ONE batched query every few seconds for the connected users; local writes poke it at once.
export interface LiveOpts {
  meBatch: (uids: string[]) => Promise<Record<string, any>>;
  pollMs?: number;      // points + heartbeat interval
  max?: number;         // max concurrent streams on this node; above it clients fall back to polling
  log?: (...a: any[]) => void;
}
type Client = { res: any; uid: string; sig: string };

export function createLive(o: LiveOpts) {
  const pollMs = o.pollMs ?? 5000, max = o.max ?? 400;
  const clients = new Set<Client>();
  let timer: any = null, catTimer: any = null, poke = new Set<string>(), pokeTimer: any = null, ver = 1, busy = false;
  const send = (c: Client, ev: string, data: any) => { try { c.res.write(`event: ${ev}\ndata: ${JSON.stringify(data)}\n\n`); c.res.flush?.(); } catch { drop(c); } };
  const drop = (c: Client) => { clients.delete(c); if (!clients.size && timer) { clearInterval(timer); timer = null; } };
  async function pushMe(uids: string[]) {
    if (!uids.length) return;
    let m: Record<string, any> = {};
    try { m = await o.meBatch(uids); } catch (e: any) { o.log?.('[live] me query failed', String(e?.message || e).slice(0, 100)); return; }
    for (const c of [...clients]) {
      if (!c.uid || !uids.includes(c.uid)) continue;
      const v = m[c.uid]; if (!v) continue;
      const sig = JSON.stringify(v);
      if (sig !== c.sig) { c.sig = sig; send(c, 'me', v); }
    }
  }
  async function tick() {
    if (busy) return; busy = true;
    try {
      for (const c of [...clients]) { try { c.res.write(': hb\n\n'); c.res.flush?.(); } catch { drop(c); } }
      await pushMe([...new Set([...clients].map((c) => c.uid).filter(Boolean))].slice(0, 500));
    } finally { busy = false; }
  }
  return {
    count: () => clients.size,
    version: () => ver,
    /** Open a stream. Returns false when the node is full (caller answers 503 and the client polls instead). */
    sse(req: any, res: any, uid: string): boolean {
      if (clients.size >= max) return false;
      res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8', 'Cache-Control': 'no-store, no-transform', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
      res.write('retry: 4000\n\n');
      const c: Client = { res, uid, sig: '' };
      clients.add(c);
      send(c, 'hello', { v: ver });
      if (uid) void pushMe([uid]);
      if (!timer) { timer = setInterval(() => { void tick(); }, pollMs); timer.unref?.(); }
      const gone = () => drop(c);
      req.on('close', gone); res.on('close', gone); res.on('error', gone);
      return true;
    },
    /** One-shot state for the polling fallback. */
    async state(uid: string) {
      let me: any = null;
      if (uid) { try { me = (await o.meBatch([uid]))[uid] || null; } catch {} }
      return { v: ver, me };
    },
    /** The catalog changed on this node: tell every client (debounced). */
    notifyCat() {
      if (!clients.size || catTimer) { if (!clients.size) ver++; return; }
      catTimer = setTimeout(() => { catTimer = null; ver++; for (const c of [...clients]) send(c, 'cat', { v: ver }); }, 250);
      catTimer.unref?.();
    },
    /** A user's points changed through this node: refresh that user's clients now instead of waiting for the next tick. */
    pokeUser(uid: string) {
      if (!uid || !clients.size) return;
      poke.add(uid);
      if (pokeTimer) return;
      pokeTimer = setTimeout(() => { pokeTimer = null; const u = [...poke]; poke = new Set(); void pushMe(u); }, 120);
      pokeTimer.unref?.();
    },
    stop() { if (timer) clearInterval(timer); timer = null; if (catTimer) clearTimeout(catTimer); if (pokeTimer) clearTimeout(pokeTimer); for (const c of [...clients]) { try { c.res.end(); } catch {} } clients.clear(); },
  };
}
export type Live = ReturnType<typeof createLive>;
