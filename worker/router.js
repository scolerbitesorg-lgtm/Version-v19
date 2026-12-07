// Free Cloudflare Worker: routes visitors to a healthy StudyStreamo node.
// Deploy by hand later (wrangler or the dashboard). Settings (Worker variables):
//   SEED_NODES   comma list of node base URLs, e.g. https://a.example.com,https://b.example.net  (at least one)
//   MODE         "redirect" (default, cheapest) or "proxy"
// Free plan = 100,000 Worker requests/day in total. Proxy mode spends one request per video range request, so
// use redirect mode (or the client-side picker in src/cluster-client.ts) for streaming traffic.
const TTL_MS = 30_000;
let cache = { at: 0, nodes: [] };

async function probe(base) {
  const t0 = Date.now();
  try {
    const r = await fetch(base + '/api/cluster/self', { signal: AbortSignal.timeout(2500), cf: { cacheTtl: 0 } });
    if (!r.ok) return null;
    const j = await r.json();
    if (!j || j.ok !== true) return null;
    const load = (Number(j.streamsActive) || 0) / Math.max(1, Number(j.maxStreams) || 1);
    return { base, ms: Date.now() - t0, leader: !!j.leader, load, shed: !!j.shed };
  } catch { return null; }
}

async function liveNodes(env) {
  if (Date.now() - cache.at < TTL_MS && cache.nodes.length) return cache.nodes;
  const seeds = String(env.SEED_NODES || '').split(',').map((s) => s.trim().replace(/\/+$/, '')).filter(Boolean);
  const all = new Set(seeds);
  for (const s of seeds) { // discover more nodes from the shared registry
    try {
      const r = await fetch(s + '/api/cluster/nodes', { signal: AbortSignal.timeout(2500) });
      const j = await r.json();
      for (const n of j.nodes || []) if (n.url) all.add(String(n.url).replace(/\/+$/, ''));
      break;
    } catch { /* try next seed */ }
  }
  const res = (await Promise.all([...all].map(probe))).filter(Boolean).filter((n) => !n.shed);
  if (res.length) cache = { at: Date.now(), nodes: res };
  return cache.nodes;
}

function pick(nodes, key) {
  // lowest load wins; ties spread by a hash of the visitor so one video session sticks to one node
  const best = Math.min(...nodes.map((n) => n.load));
  const pool = nodes.filter((n) => n.load <= best + 0.15);
  let h = 0; for (const ch of key) h = (h * 31 + ch.charCodeAt(0)) >>> 0;
  return pool[h % pool.length];
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    const nodes = await liveNodes(env);
    if (!nodes.length) return new Response('No node available', { status: 503, headers: { 'Retry-After': '10' } });
    const isWrite = !['GET', 'HEAD', 'OPTIONS'].includes(req.method) && (url.pathname.startsWith('/api/admin') || url.pathname.startsWith('/api/telegram'));
    let target;
    if (isWrite) target = nodes.find((n) => n.leader) || nodes[0]; // writes only work on the leader
    else target = pick(nodes, req.headers.get('cf-connecting-ip') || '0');
    const dest = target.base + url.pathname + url.search;
    const streaming = url.pathname.startsWith('/api/stream') || url.pathname.startsWith('/api/media');
    if (String(env.MODE || 'redirect') === 'redirect' && streaming && req.method === 'GET') return Response.redirect(dest, 307);
    const h = new Headers(req.headers); h.set('x-forwarded-host', url.host);
    return fetch(new Request(dest, { method: req.method, headers: h, body: ['GET', 'HEAD'].includes(req.method) ? undefined : req.body, redirect: 'manual' }));
  },
};
