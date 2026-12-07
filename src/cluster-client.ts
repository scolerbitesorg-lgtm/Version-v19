// Client-side node picker: no server in the middle, no Worker quota. The site HTML can come from anywhere; call
// pickNode() once, remember the result for the session, and send API / stream calls to that base URL.
export interface NodeInfo { base: string; ms: number; load: number }

export async function pickNode(seeds: string[], timeoutMs = 2500, f: typeof fetch = fetch): Promise<string | null> {
  const bases = new Set(seeds.map((s) => s.replace(/\/+$/, '')).filter(Boolean));
  for (const s of [...bases]) { // add nodes learned from the registry
    try {
      const r = await f(s + '/api/cluster/nodes', { signal: AbortSignal.timeout(timeoutMs) });
      const j: any = await r.json();
      for (const n of j.nodes || []) if (n.url) bases.add(String(n.url).replace(/\/+$/, ''));
      break;
    } catch { /* next seed */ }
  }
  const probed = await Promise.all([...bases].map(async (base): Promise<NodeInfo | null> => {
    const t0 = Date.now();
    try {
      const r = await f(base + '/api/cluster/self', { signal: AbortSignal.timeout(timeoutMs), cache: 'no-store' });
      const j: any = await r.json();
      if (!j?.ok || j.shed) return null;
      return { base, ms: Date.now() - t0, load: (Number(j.streamsActive) || 0) / Math.max(1, Number(j.maxStreams) || 1) };
    } catch { return null; }
  }));
  const ok = probed.filter((x): x is NodeInfo => !!x);
  if (!ok.length) return null;
  ok.sort((a, b) => (a.load > 0.85 ? 1 : 0) - (b.load > 0.85 ? 1 : 0) || a.ms - b.ms);
  return ok[0].base;
}
